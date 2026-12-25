#![recursion_limit = "256"]

use rtdb_cell::seat::Seat;
use rtdb_database::serving::HostedDatabase;
mod fixtures;

use rtdb_value::labels::{DecisionVisibility, ReaderScope};
use std::collections::BTreeSet;
use std::sync::Arc;
use std::time::Duration;

use rtdb_database::held_read::HeldRead;
use rtdb_database::read_capture::CapturedHead;
use rtdb_database::read_progress::InflightBasis;
use rtdb_database::read_selector::ReadSelector;
use rtdb_database::{AttachmentHealth, DatabaseHandle};
use rtdb_database::feeds::{ChangeImages, ChangeKind, ChangeOrder, Changes};
use rtdb_session::serving::Attachment;
use rtdb_typed::changes::Reach;
use rtdb_session::ServingScope;
use rtdb_value::coord::{Cut as Basis, TimedCut as Cut, Version};
use rtdb_value::error::{Anomaly, AnomalyCategory, Kind, Result};
use rtdb_value::id::TableRef;
use rtdb_value::timestamp::Timestamp;
use tokio_util::sync::CancellationToken;

use std::sync::atomic::{AtomicI64, Ordering};

use rtdb_tx::transaction_api::TRANSACT_REQUIRES;
use rtdb_query::{CatalogSnapshot, DatabaseSnapshot, PreparedQuery, QueryContext, QueryOptions};
use rtdb_tx::transact::{CatalogEffect, Cell, Effects, Row, RowEffect, GuardedWrite, Window};
use rtdb_tx::transaction_api::settlement::Outcome;
use rtdb_value::{id::EntityId, time::Interval, ordered::StructFields, value::Value};
use uuid::Uuid;

use fixtures::hosted_cell::HostedCell;

fn write(key: u8, title: &str, before: Option<Timestamp>) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![key; 16]).unwrap(),
        require: vec![],
        window: Window {
            not_before: None,
            before,
        },
        guards: vec![],
        requires: vec![],
        then: Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "notes"),
            rows: vec![Row {
                id: EntityId::Integer(1),
                valid: None,
                cells: StructFields::from([(
                    "title".into(),
                    Cell::Value(Value::Utf8(title.into())),
                )]),
            }],
            if_absent: false,
        }]),
        otherwise: Effects::default(),
    }
}

fn latest() -> ReadSelector { ReadSelector::latest() }

/// The titles a statement over `read` reads, opening the table it scans.
async fn titles(read: HeldRead, cell: &HostedCell) -> Vec<Value> {
    let cut = read.cut();
    let snapshot = DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(&cell.buffers), rtdb_query::open_source).unwrap();
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)])).unwrap();
    let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.recorded_time.unwrap_or(Timestamp(10)), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new())
        .unwrap();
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

#[tokio::test]
async fn a_new_hosted_attachment_refuses_even_root_until_explicitly_opened() {
    use rtdb_database::serving::AttachmentAccess;

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let seat = Seat::new(cell.writer(id, 1).await);
    let attachment = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    assert_eq!(attachment.authorize_provisioned(Some(rtdb_domain::tenant::TenantMember::Local { subject: "rtdb", incarnation: rtdb_domain::tenant::AccountIncarnation::ROOT })).unwrap_err().code, rtdb_database::errors::DATABASE_NOT_GRANTED);
    assert!(attachment.with_attachment_access(AttachmentAccess::Open).authorize_provisioned(Some(rtdb_domain::tenant::TenantMember::Local { subject: "rtdb", incarnation: rtdb_domain::tenant::AccountIncarnation::ROOT })).is_ok());
}

#[tokio::test]
async fn a_scratch_database_refuses_writes() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let cancellation = CancellationToken::new();
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    let scratch = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory)));

    assert_eq!(scratch.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap_err().code.name, "rtdb/no-writer");
}

#[tokio::test]
async fn a_cancelled_write_leaves_its_key_unsettled() {
    let (_cell, _clock, writer, _seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let error = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap_err();
    assert_eq!(error.code, rtdb_database::errors::REQUEST_CANCELLED);
    assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
    assert_eq!(error.retry(), rtdb_value::error::Retry::ResolveFirst);
}

/// The writer may have the call when it is cancelled, and a Stage or an Abandon has no receipt that a later call compares.
#[tokio::test]
async fn a_cancelled_stage_or_abandon_is_not_told_as_not_applied() {
    use rtdb_tx::publication::{Part, PartCell, PartKey, PublicationId};

    let (cell, _clock, _writer, seat) = clocked_writer().await;
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let binding = driver.adapter_submit_writer().await.unwrap();
    let id = PublicationId {
        database: binding.db_log, principal: [4; 32], key: rtdb_value::retry_identity::RetryIdentity::perpetual([1; 16]).unwrap(),
    };
    let cancellation = CancellationToken::new();
    cancellation.cancel();
    let staged = driver.adapter_stage_publication(
        binding, None, id.clone(), PartKey { cell: PartCell::HOME, name: b"part".to_vec() }, None,
        Part::new(vec![], vec![note_write(b"k", Some("one"))], None).unwrap(), DecisionVisibility::unrestricted(), &cancellation,
    ).await.unwrap_err();
    let abandoned = driver.adapter_abandon(binding, None, id, [0; 32], &cancellation).await.unwrap_err();
    for error in [staged, abandoned] {
        assert_eq!(error.code, rtdb_database::errors::REQUEST_CANCELLED);
        assert_eq!(error.effect(), rtdb_value::error::OutcomeEffect::MayHaveApplied);
    }
}

#[tokio::test]
async fn a_followed_query_reads_the_replica_s_applied_cut_and_reports_the_writer_head() {
    async fn titles(context: &Arc<QueryContext>, sql: &str) -> Vec<Value> {
        let prepared = rtdb_sql::prepare_in(sql, &context.catalog, &Default::default(), &context.memory).unwrap();
        let mut rows = PreparedQuery::from_prepared(prepared, &context.memory).unwrap()
            .execute(Arc::clone(context), Vec::new()).await.unwrap();
        let mut values = Vec::new();
        while let Some(result) = rows.next_batch().await.unwrap() {
            let batch = result.as_record_batch();
            for index in 0..batch.num_rows() {
                values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index).unwrap());
            }
        }
        values
    }

    let id = Uuid::from_u128(1);
    let clock = Arc::new(AtomicI64::new(10));
    let node_clock = {
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::Relaxed)))
    };
    let cell = HostedCell::new(node_clock);
    let (memory, buffers) = (Arc::clone(&cell.memory), Arc::clone(&cell.buffers));
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let mut initial = write(1, "one", None);
    let RowEffect::Put { rows, .. } = &mut initial.then.rows[0] else { panic!() };
    rows.push(Row {
        id: EntityId::Integer(2),
        cells: StructFields::from([("title".into(), Cell::Value(Value::Utf8("other".into())))]),
        ..rows[0].clone()
    });
    let first = writer.transact(initial).await.unwrap();
    let head = CapturedHead::from(writer.applied_head().await.unwrap());
    let original = head.read(head.cut(), &[TableRef::new("public", "notes")]).await.unwrap();
    let follower = Arc::new(Attachment::new(HostedDatabase::new(DatabaseHandle::follow(std::sync::Arc::new(cell.reader(id).await)).await.unwrap(), Arc::clone(&memory))));
    let reader = follower.follower().unwrap();
    let second = writer.transact(write(2, "two", Some(Timestamp(20)))).await.unwrap();
    let cancellation = CancellationToken::new();
    let select = |at, progress| reader.query(at, Timestamp(10), progress, &cancellation);

    // No reader drives the follower: its replica follows the log, and admits the writer's second write once applied.
    let until = rtdb_effects::system::monotonic().now().saturating_add(Duration::from_secs(10));
    follower.placed().handle().admitted_head(second.basis.position(), until).await.unwrap();
    let (local, evidence) = select(ReadSelector::latest(), true).await.unwrap();
    assert_eq!(local.cut().basis, second.basis);
    let evidence = evidence.unwrap();
    assert_eq!(evidence.writer_head, second.basis);
    assert!(evidence.writer_head_position >= evidence.applied_position);
    assert_eq!(select(ReadSelector::at_least(first.basis), false).await.unwrap().0.cut().basis, second.basis);
    assert_eq!(select(ReadSelector::exact(first.basis), false).await.unwrap().0.cut().basis, first.basis);
    let unwritten = Basis::new(*id.as_bytes(), second.basis.position() + 1);
    assert_eq!(select(ReadSelector::at_least(unwritten), false).await.err().unwrap().code.name, "rtdb/basis-ahead");
    assert_eq!(select(ReadSelector::exact(first.basis).with_floor(Some(second.basis)), false).await.err().unwrap().code.name, "rtdb/snapshot-before-floor");
    assert_eq!(select(ReadSelector::exact(first.basis).with_floor(Some(unwritten)), false).await.err().unwrap().code.name, "rtdb/basis-ahead");
    assert_eq!(select(ReadSelector::exact(Basis::new([5; 16], 0)), false).await.err().unwrap().code.name, "rtdb/foreign-basis");

    let (scope, _) = reader.query(ReadSelector::exact(first.basis), Timestamp(200), false, &cancellation).await.unwrap();
    assert_eq!(scope.cut().basis, first.basis);
    let context = |snapshot: DatabaseSnapshot| {
        let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)])).unwrap();
        let settings = rtdb_query::ReadSettings { system_time_cap: Some(first.system_time), ..rtdb_query::ReadSettings::at(first.system_time, "UTC", rtdb_value::labels::ReaderScope::Unrestricted, rtdb_query::DeliveryGuard::Unguarded(rtdb_query::Unguarded::Internal)) };
        QueryContext::hosted(catalog, rtdb_query::QueryHost::detached(), rtdb_query::Observation::unobserved(), settings, Arc::clone(&memory), QueryOptions::default(), &cancellation, &cancellation).unwrap()
    };
    let original = context(DatabaseSnapshot::new(vec![original.into_engine_read()], Arc::clone(&buffers), rtdb_query::open_source));
    let retained = context(DatabaseSnapshot::admitted(scope.into_admitted(), Arc::clone(&buffers), rtdb_query::open_source).unwrap());
    retained.retain_wire_scope(rtdb_effects::system::monotonic().now().saturating_add(Duration::from_secs(2))).await.unwrap();
    for (sql, expected) in [
        ("SELECT title FROM notes WHERE _id = 1", vec![Value::Utf8("one".into())]),
        ("SELECT title FROM notes WHERE _id = 3", vec![]),
        ("SELECT title FROM notes ORDER BY _id LIMIT 1", vec![Value::Utf8("one".into())]),
        ("SELECT title FROM notes ORDER BY _id LIMIT 1 OFFSET 1", vec![Value::Utf8("other".into())]),
    ] {
        let page = retained.for_wire_scope_page(&cancellation);
        assert_eq!(titles(&original, sql).await, expected);
        assert_eq!(titles(&page, sql).await, expected);
    }

}

#[tokio::test]
async fn multi_serving_uses_the_settled_cut_for_queries_and_change_pages() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    let buffers = Arc::clone(&cell.buffers);
    cell.create(id).await;
    let driver = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancel = CancellationToken::new();
    let first = driver
        .write().transact(write(1, "one", None).into(), &cancel)
        .await
        .unwrap();
    let second = driver
        .write().transact(write(2, "two", Some(Timestamp(20))).into(), &cancel)
        .await
        .unwrap();
    assert_eq!(second.outcome, Outcome::Then);
    assert_eq!(second.basis.position(), first.basis.position() + 1);
    assert!(driver.write().tx_status(&rtdb_value::retry_identity::RetryIdentity::perpetual(vec![2; 16]).unwrap(), &cancel).await.unwrap().replayed);

    let view = driver.query().admit(ReadSelector::linearizable(), Timestamp(11), &cancel).await.unwrap();
    assert_eq!(view.cut().basis, second.basis);
    let catalog = CatalogSnapshot::new(
        "rtdb",
        std::collections::BTreeMap::from([(
            "rtdb".into(),
            DatabaseSnapshot::admitted(view.into_admitted(), buffers, rtdb_query::open_source).unwrap(),
        )]))
    .unwrap();
    let prepared = rtdb_sql::prepare_in(
        "SELECT title FROM notes",
        &catalog,
        &Default::default(),
        &cell.memory,
    )
    .unwrap();
    let context = QueryContext::new(
        catalog,
        Arc::clone(&cell.memory),
        Timestamp(11),
        "UTC",
        rtdb_value::labels::ReaderScope::Unrestricted,
        QueryOptions::default(),
        &cancel,
    )
    .unwrap();
    let mut cursor = PreparedQuery::from_prepared(prepared, &cell.memory)
        .unwrap()
        .execute(context, Vec::new())
        .await
        .unwrap();
    let result = cursor.next_batch().await.unwrap().unwrap();
    let batch = result.as_record_batch();
    assert_eq!(batch.num_rows(), 1);
    assert_eq!(
        rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0)
            .unwrap(),
        Value::Utf8("two".into())
    );

    let changes = || Changes {
        tables: BTreeSet::new(),
        after: Some(first.basis),
        until: Some(second.basis),
        order: ChangeOrder::Ascending,
        images: ChangeImages::Both,
        limit: 1,
        wait: Duration::ZERO,
    };
    let page = driver.feed().changes(changes(), &cancel).await.unwrap();
    assert_eq!(page.coverage.reach(), Reach::Whole);
    assert_eq!(page.through, second.basis);
    assert_eq!(page.groups.len(), 1);
    let [closed, opened] = page.groups[0].rows.as_slice() else { panic!("expected a closure and an opening"); };
    assert!(matches!(closed.kind, ChangeKind::Closed));
    assert!(matches!(opened.kind, ChangeKind::Opened));
    assert_eq!(
        closed.before.as_ref().unwrap()["title"],
        Value::Utf8("one".into())
    );
    assert_eq!(
        opened.after.as_ref().unwrap()["title"],
        Value::Utf8("two".into())
    );

}

#[tokio::test]
async fn a_waiting_change_page_answers_when_the_next_write_applies() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let driver = Arc::new(Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory))));
    let cancel = CancellationToken::new();
    let first = driver.write().transact(write(1, "one", None).into(), &cancel).await.unwrap();
    let wait = Duration::from_secs(30);
    let request = Changes {
        tables: BTreeSet::new(), after: Some(first.basis), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait,
    };
    let waiting = tokio::spawn({
        let (driver, cancel) = (Arc::clone(&driver), cancel.clone());
        async move { driver.feed().changes(request, &cancel).await }
    });
    tokio::task::yield_now().await;
    let second = driver.write().transact(write(2, "two", None).into(), &cancel).await.unwrap();
    let page = tokio::time::timeout(Duration::from_secs(10), waiting).await
        .expect("the page answers when the write applies, not when the wait runs out").unwrap().unwrap();
    assert_eq!(page.groups.len(), 1);
    assert_eq!(page.through, second.basis);
}

#[tokio::test]
async fn multi_serving_scoped_requires_preserves_projected_coordinates() {
    use rtdb_tx::transact::{Guard, Version};
    use rtdb_value::{error::ForbiddenKind, labels::LabelScope};

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let driver = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    assert!(driver.write().features().contains(&TRANSACT_REQUIRES));
    let cancel = CancellationToken::new();
    let mut declared = write(1, "declaration", None);
    declared.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    }.into();
    assert_eq!(driver.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
    let labelled = |key, label, id| {
        let mut submission = write(key, "row", None);
        let RowEffect::Put { rows, .. } = &mut submission.then.rows[0] else { unreachable!() };
        rows[0].id = EntityId::Integer(id);
        rows[0].valid = Some(Interval::ALL.into());
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
        submission
    };
    let scope = ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
        receipt_namespace: [7; 32], hold: None,
    };
    let receipt = driver.write().transact_scoped(labelled(2, 1, 1).into(), scope.clone(), &cancel).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);
    assert_eq!(receipt.basis.position(), 1, "the first visible write advances the live projected basis");
    let raw = driver.write().transact(labelled(3, 2, 2).into(), &cancel).await.unwrap();
    let view = driver.query().query_scoped(ReadSelector::linearizable(), Some(Timestamp(11)), Timestamp(11), &scope, &cancel).await.unwrap();
    assert_eq!(view.cut.basis, receipt.basis);
    assert_eq!(raw.outcome, Outcome::Then);
    assert_eq!(view.cut.basis.database_id(), raw.basis.database_id());
    assert!(view.cut.basis.position() < raw.basis.position());
    let claim = view.claim.unwrap();
    let changes = || Changes {
        tables: BTreeSet::new(), after: Some(receipt.basis), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
    };
    let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap().page;
    assert_eq!(page.through, receipt.basis);
    assert!(page.groups.is_empty());
    let key2 = rtdb_value::retry_identity::RetryIdentity::perpetual(vec![2; 16]).unwrap();
    let status = driver.write().tx_status_scoped(&key2, &scope, &cancel).await.unwrap();
    assert_eq!(status.basis, receipt.basis);
    assert!(status.replayed);
    assert!(driver.write().tx_status(&key2, &cancel).await.is_err());

    let version = |id, expect| Guard::Version {
        table: TableRef::new("public", "notes"),
        id: EntityId::Integer(id), valid_at: None, expect,
    };
    let mut transaction = labelled(4, 1, 3);
    transaction.require.push(TRANSACT_REQUIRES.into());
    // trust.allium DecisionClearance: a condition on a row the request does not put refuses alike whether that row is
    // hidden (2), visible (1) or absent (7), before any version is read.
    for guard in [Guard::Unchanged(claim), version(2, Version::Absent), version(1, Version::Present), version(7, Version::Absent)] {
        let mut protected = transaction.clone();
        protected.requires = vec![guard];
        let error = driver.write().transact_scoped(protected.into(), scope.clone(), &cancel).await.unwrap_err();
        assert_eq!(error.kind, Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable));
    }
    transaction.requires = vec![version(4, Version::Absent), version(3, Version::Present)];
    transaction.guards = vec![version(3, Version::Present)];
    transaction.otherwise = labelled(5, 1, 4).then;

    let refused = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
    assert_eq!(refused.outcome, Outcome::Refused {
        error: Anomaly::from_code(rtdb_tx::errors::REQUIREMENT_FAILED, "Requirement 1 failed"),
    });
    assert_eq!(refused.basis, receipt.basis);
    assert!(refused.system_time > raw.system_time, "the refusal keeps its own ordered receipt time");
    assert!(driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap().page.groups.is_empty());
    let mut replayed = refused;
    replayed.replayed = true;
    let retry = driver.write().transact_scoped(transaction.clone().into(), scope.clone(), &cancel).await.unwrap();
    assert_eq!(retry, replayed);
    assert_eq!(driver.write().tx_status_scoped(&transaction.key, &scope, &cancel).await.unwrap(), replayed);
    assert_eq!(driver.write().tx_status(&transaction.key, &cancel).await.unwrap_err().code.name, "rtdb/unknown-transaction");

    transaction.key = rtdb_value::retry_identity::RetryIdentity::perpetual(vec![5; 16]).unwrap();
    transaction.requires.truncate(1);
    let query = driver.query();
    let next_visible = rtdb_value::coord::Cut::new(receipt.basis.database_id(), 2);
    let mut waiting = Box::pin(query.query_scoped(ReadSelector::at_least(next_visible), None, Timestamp(11), &scope, &cancel));
    assert!(tokio::time::timeout(Duration::from_millis(20), &mut waiting).await.is_err());

    let selected = driver.write().transact_scoped(transaction.into(), scope.clone(), &cancel).await.unwrap();
    assert_eq!(selected.outcome, Outcome::Otherwise { failed: vec![0] });
    assert_eq!(selected.basis.position(), 2, "hidden writes and refused requirements leave the projected basis where it was");
    let admitted = tokio::time::timeout(Duration::from_secs(10), waiting).await.unwrap().unwrap();
    assert_eq!(admitted.cut.basis, next_visible);
    let page = driver.feed().changes_scoped(changes(), &scope, &cancel).await.unwrap().page;
    assert_eq!(page.through, selected.basis);
    let [group] = page.groups.as_slice() else { panic!("expected one change group"); };
    let [row] = group.rows.as_slice() else { panic!("expected one changed row"); };
    assert_eq!(row.id, EntityId::Integer(4));
}

/// A scope counts the batches that take a row from it, not only those that give it one: a delete and a move to a label it
/// does not read each advance its projected basis and close the row in its feed. Negative control: with the labels of the
/// written rows alone, both batches are passed in silence and the reader keeps the row.
#[tokio::test]
async fn a_scoped_feed_closes_a_row_that_a_delete_or_a_new_label_takes_away() {
    use rtdb_value::labels::LabelScope;

    let (_cell, clock, writer, _) = clocked_writer().await;
    let cancel = CancellationToken::new();
    let mut declared = write(1, "declaration", None);
    declared.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    }.into();
    let declared = writer.write().transact(declared.into(), &cancel).await.unwrap();
    assert_eq!(declared.outcome, Outcome::Then);
    let labelled = |key, label, id| {
        let mut submission = write(key, "row", None);
        let RowEffect::Put { rows, .. } = &mut submission.then.rows[0] else { unreachable!() };
        rows[0].id = EntityId::Integer(id);
        rows[0].valid = Some(Interval::ALL.into());
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
        submission
    };
    let scope = |label| ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![label]]), write: BTreeSet::from([vec![label]]) },
        receipt_namespace: [7; 32], hold: None,
    };
    for (key, label, id) in [(2, 1, 1), (3, 1, 2)] {
        writer.write().transact(labelled(key, label, id).into(), &cancel).await.unwrap();
    }
    let (writer, cancel) = (&writer, &cancel);
    let page = |scope: ServingScope, after: u64| async move {
        let after = Basis::new(scope.labels.main_read_database_id(declared.basis.database_id()), after);
        writer.feed().changes_scoped(Changes {
            tables: BTreeSet::new(), after: Some(after), until: None,
            order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait: Duration::ZERO,
        }, &scope, cancel).await.unwrap().page
    };
    clock.advance_to(20);
    let mut delete = write(4, "row", None);
    delete.then.rows = vec![RowEffect::Delete {
        table: TableRef::new("public", "notes"), ids: vec![EntityId::Integer(1)], valid: Some(Interval::ALL.into()),
    }];
    writer.write().transact(delete.into(), cancel).await.unwrap();
    clock.advance_to(30);
    writer.write().transact(labelled(5, 2, 2).into(), cancel).await.unwrap();

    let closed = page(scope(1), 2).await;
    assert_eq!(closed.through.position(), 4);
    let rows = |page: &rtdb_database::feeds::ChangePage| page.groups.iter().map(|group| (
        group.cut.basis.position(),
        group.rows.iter().map(|row| (row.id.clone(), row.before.is_some(), row.after.is_some())).collect::<Vec<_>>(),
    )).collect::<Vec<_>>();
    assert_eq!(rows(&closed), [
        (3, vec![(EntityId::Integer(1), true, false)]),
        (4, vec![(EntityId::Integer(2), true, false)]),
    ]);
    // The other scope sees the row arrive in its first batch, and learns of no delete.
    let arrived = page(scope(2), 0).await;
    assert_eq!(rows(&arrived), [(1, vec![(EntityId::Integer(2), false, true)])]);
}

/// Every commit writes the same row again, and together its versions hold more than one change group may read. Negative
/// control: with the whole history read for the image before, both pages are refused as out of memory.
#[tokio::test]
async fn a_change_page_of_a_row_with_a_long_history_reads_only_what_stood_before() {
    use rtdb_database::feeds::CHANGE_IMAGE_READ_BYTES;
    use rtdb_value::labels::LabelScope;

    const VERSIONS: u64 = 1_200;
    let (_cell, _clock, writer, seat) = clocked_writer().await;
    let cancel = CancellationToken::new();
    let title = |version: u64| format!("{version:08}{}", "x".repeat(8 << 10));
    assert!(VERSIONS * (8 << 10) > CHANGE_IMAGE_READ_BYTES);
    let mut declared = write(1, "declaration", None);
    declared.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    }.into();
    let declared = writer.write().transact(declared.into(), &cancel).await.unwrap().basis;
    for version in 1..=VERSIONS {
        let mut next = write(1, &title(version), None);
        next.key = rtdb_value::retry_identity::RetryIdentity::perpetual([&[2; 8][..], &version.to_be_bytes()].concat()).unwrap();
        let RowEffect::Put { rows, .. } = &mut next.then.rows[0] else { unreachable!() };
        rows[0].valid = Some(Interval::ALL.into());
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
        writer.write().transact(next.into(), &cancel).await.unwrap();
        if version % 400 == 0 { seat.maintenance().retained_root(None).await.unwrap(); }
    }

    let scope = ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
        receipt_namespace: [7; 32], hold: None,
    };
    let request = |database: [u8; 16], after: u64| Changes {
        tables: BTreeSet::new(), after: Some(Basis::new(database, after)), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 2, wait: Duration::ZERO,
    };
    for behind in [1, 300] {
        let version = VERSIONS - behind + 1;
        let whole = writer.feed().changes(request(declared.database_id(), declared.position() + version - 1), &cancel).await.unwrap();
        // The scope counts no declaration, so its positions are the versions.
        let line = scope.labels.main_read_database_id(declared.database_id());
        let scoped = writer.feed().changes_scoped(request(line, version - 1), &scope, &cancel).await.unwrap().page;
        for page in [&whole, &scoped] {
            let [closed, opened] = page.groups[0].rows.as_slice() else { panic!("one closure and one opening") };
            assert_eq!(closed.before.as_ref().unwrap()["title"], Value::Utf8(title(version - 1)), "{behind} behind");
            assert_eq!(opened.after.as_ref().unwrap()["title"], Value::Utf8(title(version)), "{behind} behind");
        }
    }
}

/// An erase leaves no image to show, so it ends the feed of each reader who may hold the row, with the answer an expired
/// cursor gets, after the changes before it are delivered. A scope that never could read the row reads on and learns of no
/// erase, and a feed from genesis holds nothing. Negative control: with `erase_end` answering none, the first scope and the
/// unrestricted reader pass the erase in silence and keep the row.
#[tokio::test]
async fn an_erase_ends_the_feed_of_a_reader_who_may_hold_the_row_and_no_other() {
    use rtdb_value::labels::LabelScope;

    let (cell, clock, writer, _) = clocked_writer().await;
    let cancel = CancellationToken::new();
    let mut declared = write(1, "declaration", None);
    declared.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    }.into();
    let declared = writer.write().transact(declared.into(), &cancel).await.unwrap().basis;
    let labelled = |key, label, id| {
        let mut submission = write(key, "row", None);
        let RowEffect::Put { rows, .. } = &mut submission.then.rows[0] else { unreachable!() };
        rows[0].id = EntityId::Integer(id);
        rows[0].valid = Some(Interval::ALL.into());
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
        submission
    };
    let scope = |label| ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![label]]), write: BTreeSet::from([vec![label]]) },
        receipt_namespace: [7; 32], hold: None,
    };
    for (key, label, id) in [(2, 1, 1), (3, 2, 2), (4, 1, 3)] {
        clock.advance_to(i64::from(key) * 10);
        writer.write().transact(labelled(key, label, id).into(), &cancel).await.unwrap();
    }
    clock.advance_to(50);
    cell.pass_writes();
    let erased = writer.write().transact(erase_note(5, 1).into(), &cancel).await.unwrap().basis;
    clock.advance_to(60);
    writer.write().transact(labelled(6, 2, 4).into(), &cancel).await.unwrap();

    let request = |after: Basis| Changes {
        tables: BTreeSet::new(), after: Some(after), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait: Duration::ZERO,
    };
    let (writer, cancel) = (&writer, &cancel);
    let page = |scope: ServingScope, after: u64| async move {
        let after = Basis::new(scope.labels.main_read_database_id(declared.database_id()), after);
        writer.feed().changes_scoped(request(after), &scope, cancel).await.map(|page| page.page)
    };
    let ids = |page: &rtdb_database::feeds::ChangePage| page.groups.iter()
        .flat_map(|group| group.rows.iter().map(|row| (group.cut.basis.position(), row.id.clone()))).collect::<Vec<_>>();

    let before = page(scope(1), 1).await.unwrap();
    assert_eq!((ids(&before), before.through.position(), before.coverage.reach()), (vec![(2, EntityId::Integer(3))], 2, Reach::More));
    let ended = page(scope(1), 2).await.err().unwrap();
    assert_eq!((ended.code, ended.message), {
        let expired = rtdb_database::feeds::cursor_expired();
        (expired.code, expired.message)
    });
    assert_eq!(page(scope(1), 3).await.unwrap().groups.len(), 0, "a cursor past the erase reads on");

    let other = page(scope(2), 1).await.unwrap();
    assert_eq!((ids(&other), other.through.position(), other.coverage.reach()), (vec![(2, EntityId::Integer(4))], 2, Reach::Whole));

    let unscoped = |after: u64| async move { writer.feed().changes(request(Basis::new(declared.database_id(), after)), cancel).await };
    assert_eq!(unscoped(erased.position() - 1).await.err().unwrap().code.name, "rtdb/cursor-expired");
    assert!(unscoped(erased.position()).await.is_ok());
    assert!(unscoped(0).await.is_ok(), "a reader from genesis holds no row");
}

/// The record that reflects a parent's erase in a fork names no label. Every reader of a label is told of it.
#[tokio::test]
async fn a_forks_record_of_its_parents_erase_ends_the_feed_of_a_reader_of_a_label() {
    use rtdb_value::labels::LabelScope;

    let (cell, clock, parent, seat) = clocked_writer().await;
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancel = CancellationToken::new();
    let mut declared = write(1, "declaration", None);
    declared.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    }.into();
    parent.write().transact(declared.into(), &cancel).await.unwrap();
    let mut labelled = write(2, "row", None);
    let RowEffect::Put { rows, .. } = &mut labelled.then.rows[0] else { unreachable!() };
    rows[0].id = EntityId::Integer(1);
    rows[0].valid = Some(Interval::ALL.into());
    rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
    clock.advance_to(20);
    parent.write().transact(labelled.into(), &cancel).await.unwrap();
    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let writer = Arc::new(cell.writer(child_id, 1).await);
    let child = Attachment::new(HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory)));
    let labels = LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) };
    let request = Changes {
        tables: BTreeSet::new(), after: Some(Basis::new(labels.main_read_database_id(child_id.into_bytes()), 1)), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait: Duration::ZERO,
    };
    let scope = ServingScope { labels, receipt_namespace: [7; 32], hold: None };
    assert!(child.feed().changes_scoped(request.clone(), &scope, &cancel).await.is_ok(), "nothing was erased yet");

    clock.advance_to(30);
    cell.pass_writes();
    parent.placed().handle().transact(erase_note(3, 1).into()).await.unwrap();
    cell.past_lease();
    clock.advance_to(40);
    assert!(writer.apply_lineage_masks().await.unwrap(), "the fork records the erase and no batch");
    assert_eq!(child.feed().changes_scoped(request, &scope, &cancel).await.err().unwrap().code.name, "rtdb/cursor-expired");
}

#[tokio::test]
async fn anchored_writes_route_with_or_without_a_namespace_and_visibility() {
    use rtdb_database::transaction::{AnchorRouter, AnchoredRequest, OrderedTransaction};
    use rtdb_tx::transact::Receipt;
    use rtdb_value::{error::RouteRefusal, id::Place};

    struct Router {
        namespace: Option<[u8; 32]>,
        visibility: Option<DecisionVisibility>,
    }

    #[async_trait::async_trait]
    impl AnchorRouter for Router {
        async fn route(&self, _: &DatabaseHandle, pool: &str, place: Place, request: AnchoredRequest) -> Result<Receipt> {
            assert_eq!(pool, "pool");
            assert_eq!(place, Place::At([3; 4]));
            match (request, self.namespace) {
                (AnchoredRequest::Transact { request, namespace, visibility }, Some(expected)) => {
                    assert_eq!(request.anchor, place);
                    assert_eq!(namespace, expected);
                    assert_eq!(visibility.read_scope(), self.visibility.as_ref().map_or(&ReaderScope::Unrestricted, |v| v.read_scope()));
                }
                (AnchoredRequest::InternalTransact { request, visibility }, None) => {
                    assert_eq!(request.anchor, place);
                    assert_eq!(visibility.as_ref().map(DecisionVisibility::read_scope), self.visibility.as_ref().map(DecisionVisibility::read_scope));
                }
                _ => panic!("the router received the wrong request authority"),
            }
            Err(Anomaly::from_code(Kind::Route(RouteRefusal::NotSeat).code(), "Test routing reached the seated owner"))
        }
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let handle = DatabaseHandle::open(Arc::new(cell.writer(id, 1).await));
    for (namespace, visibility) in [
        (None, None),
        (None, Some(ReaderScope::PublicOnly.for_decision())),
        (Some([4; 32]), None),
        (Some([4; 32]), Some(ReaderScope::PublicOnly.for_decision())),
    ] {
        let mut write = write(1, "placed", None);
        write.anchor = Place::At([3; 4]);
        let mut request = OrderedTransaction::from(write);
        if let Some(namespace) = namespace { request = request.with_receipt_namespace(namespace); }
        if let Some(visibility) = &visibility { request = request.with_visibility(visibility.clone()); }
        let router = Router { namespace, visibility };
        let error = handle.transact_via(request, Some((&router, "pool"))).await.unwrap_err();
        assert_eq!(error.kind, Kind::Route(RouteRefusal::NotSeat));
    }
}

#[tokio::test]
async fn native_anchor_routing_uses_cached_lineage_keys_without_confirming_a_head() {
    use futures::FutureExt;
    use rtdb_database::transaction::{AnchorRouter, AnchoredRequest, OrderedTransaction};
    use rtdb_tx::{transact::Receipt, transaction_api::request::{Anchor, ClientWrite}};
    use rtdb_value::{error::RouteRefusal, id::Place};

    struct Router(Place);

    #[async_trait::async_trait]
    impl AnchorRouter for Router {
        async fn route(&self, _: &DatabaseHandle, _: &str, place: Place, request: AnchoredRequest) -> Result<Receipt> {
            assert_eq!(place, self.0);
            match request {
                AnchoredRequest::Transact { request, namespace, .. } => {
                    assert_eq!(request.anchor, place);
                    assert_eq!(namespace, [4; 32]);
                }
                AnchoredRequest::Status { key, namespace } => {
                    assert_eq!(key, rtdb_value::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap());
                    assert_eq!(namespace, [4; 32]);
                }
                AnchoredRequest::InternalTransact { .. } => panic!("expected a namespaced request"),
            }
            Err(Anomaly::from_code(Kind::Route(RouteRefusal::NotSeat).code(), "Test routing reached the seated owner"))
        }
    }

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let anchor = Anchor { group: "customer".into(), locality: EntityId::Integer(42) };
    let head = writer.confirmed_head().await.unwrap();
    let router = Router(anchor.place(head.snapshot().lineage_keys()));
    let handle = DatabaseHandle::open(writer);
    let key = rtdb_value::retry_identity::RetryIdentity::perpetual(vec![1; 16]).unwrap();
    let request = OrderedTransaction::from_native(ClientWrite {
        client_admission_tag: None,
        key: key.clone(), require: vec![], window: Default::default(), requires: vec![], guards: vec![],
        then: Default::default(), otherwise: Default::default(), anchor: Some(anchor.clone()),
    }, cell.memory.reserve(64).unwrap()).unwrap().with_receipt_namespace([4; 32]);

    let error = handle.transact_via(request, Some((&router, "pool"))).now_or_never().unwrap().unwrap_err();
    assert_eq!(error.kind, Kind::Route(RouteRefusal::NotSeat));
    let error = handle.tx_status_anchored_via(&key, Some([4; 32]), &anchor, Some((&router, "pool")))
        .now_or_never().unwrap().unwrap_err();
    assert_eq!(error.kind, Kind::Route(RouteRefusal::NotSeat));
}

#[tokio::test]
async fn native_decisions_refuse_unreadable_versions_and_occ_conflicts() {
    use rtdb_database::transaction::OrderedTransaction;
    use rtdb_keys::claims::ClaimEvidence;
    use rtdb_value::claim::{ClaimFootprint, ClaimRegion};
    use rtdb_tx::transact::{Guard, Version};
    use rtdb_value::{error::ForbiddenKind, labels::ReaderScope};

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let driver = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancel = CancellationToken::new();
    let table = TableRef::new("public", "notes");
    let declared = single(1, CatalogEffect::Declare {
        table: table.clone(), change: fixtures::fold::label_visibility("label"),
    });
    let base = driver.write().transact(declared.into(), &cancel).await.unwrap().basis;
    let claim = driver.placed().read_tokens().seal_claim(&ClaimEvidence {
        basis: base,
        footprint: ClaimFootprint::from_regions([ClaimRegion::Table(table.clone())]),
        binding: Default::default(), live_at: None, valid_at: None,
    }).await.unwrap();

    let mut put = write(2, "private", None);
    let RowEffect::Put { rows, .. } = &mut put.then.rows[0] else { panic!("a put") };
    rows[0].valid = Some(Interval::ALL.into());
    rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(b"private".to_vec())));
    let receipt = driver.write().transact(put.into(), &cancel).await.unwrap();
    assert_eq!(receipt.outcome, Outcome::Then);

    for (key, guard) in [
        (3, Guard::Version { table, id: EntityId::Integer(1), valid_at: None, expect: Version::Absent }),
        (4, Guard::Unchanged(claim)),
    ] {
        let mut request = write(key, "validation", None);
        request.then = Effects::default();
        request.guards = vec![guard];
        let request = OrderedTransaction::from(request);
        let restricted = request.clone().with_visibility(ReaderScope::PublicOnly.for_decision());
        let error = driver.write().transact(restricted, &cancel).await.unwrap_err();
        assert_eq!(error.kind, Kind::Forbidden(ForbiddenKind::ProtectedRowUnreadable));
        let admitted = request.with_visibility(DecisionVisibility::unrestricted());
        let answer = driver.write().transact(admitted, &cancel).await.unwrap();
        assert_eq!(answer.outcome, Outcome::Otherwise { failed: vec![0] });
    }
}

#[tokio::test]
async fn a_writer_reports_its_epoch_and_unflushed_bytes_and_a_reader_reports_that_it_follows() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.placed().health().status() else { panic!("{:?}", writer.placed().health().status()) };
    writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
    let AttachmentHealth::Writing { writer_epoch, unflushed_bytes } = writer.placed().health().status() else { panic!("{:?}", writer.placed().health().status()) };
    assert_eq!(Some(writer_epoch), writer.placed().local_writer_epoch().await);
    assert!(unflushed_bytes > before, "a write is unflushed until a cut covers it");
    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    assert_eq!(reader.health().status(), AttachmentHealth::Following);
    assert!(!reader.health().finish_block().await.unwrap(), "a follower has no flush to run");
}

#[tokio::test]
async fn a_requested_block_flushes_a_writer_whose_policy_calls_for_a_cut() {
    let (_cell, clock, writer, _) = clocked_writer().await;
    writer.write().transact(write(1, "one", None).into(), &CancellationToken::new()).await.unwrap();
    let AttachmentHealth::Writing { unflushed_bytes: before, .. } = writer.placed().health().status() else { panic!("{:?}", writer.placed().health().status()) };
    clock.advance_by(61_000_000);
    assert!(writer.placed().health().finish_block().await.unwrap(), "a write past the flush age is cut");
    let AttachmentHealth::Writing { unflushed_bytes, .. } = writer.placed().health().status() else { panic!("{:?}", writer.placed().health().status()) };
    assert!(unflushed_bytes < before, "the cut absorbs the write");
}

/// A single test clock advances both the writer's wall time and the keeper witness used to stamp commits.
struct HostedClock {
    wall: Arc<AtomicI64>,
    logs: fixtures::cell_logs::CellLogs,
}

impl HostedClock {
    fn new(micros: i64) -> (HostedCell, Self) {
        let wall = Arc::new(AtomicI64::new(micros));
        let current = Arc::clone(&wall);
        let cell = HostedCell::new(Arc::new(move || Timestamp(current.load(Ordering::SeqCst))));
        let clock = Self { wall, logs: cell.logs().clone() };
        clock.advance_to(micros);
        (cell, clock)
    }

    fn now(&self) -> Timestamp {
        Timestamp(self.wall.load(Ordering::SeqCst))
    }

    /// The keepers' time may lie further on, where a test let the writes before an erase pass.
    fn advance_to(&self, micros: i64) {
        self.logs.reach_interval(micros, micros + 1);
        self.wall.store(micros, Ordering::SeqCst);
    }

    fn advance_by(&self, micros: i64) {
        self.advance_to(self.now().0 + micros);
    }
}

async fn clocked_writer() -> (HostedCell, HostedClock, Attachment, Seat) {
    let (cell, clock) = HostedClock::new(10);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let seat = Seat::new(cell.writer(id, 1).await);
    let writer = Attachment::new(HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)));
    (cell, clock, writer, seat)
}

#[tokio::test]
async fn a_materialized_changes_page_releases_its_source_pin_before_egress_drains() {
    use rtdb_database::delivery::{RegionServed, UnjudgedGrant, egress::StreamEgress};
    use rtdb_query::{Observation, QueryDeliveryGuard, QueryHost, ReadSettings};
    use rtdb_tx::floor::FloorHolder;

    struct WriterRelease(Arc<HostedDatabase>);

    #[async_trait::async_trait]
    impl QueryDeliveryGuard for WriterRelease {
        async fn check(&self, _: &CancellationToken) -> Result<RegionServed> { self.0.handle().require_region() }

        async fn still_reads(&self, lost: &rtdb_query::LostFile) -> Result<bool> {
            rtdb_session::restart::still_reads(self.0.handle(), lost).await
        }
    }

    let (cell, clock) = HostedClock::new(1_000_000);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let database = Arc::new(HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory)));
    let first = database.transact(write(1, "before", None).into()).await.unwrap();
    let (pin, held) = writer.pin_read(first.basis.version()).await.unwrap();
    let snapshot = held.snapshot().clone().with_catalog_read(Arc::new(pin));
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([
        ("rtdb".into(), DatabaseSnapshot::from_read(
            rtdb_fold_persisted::read::over_bare_snapshot(snapshot), Arc::clone(&cell.buffers), rtdb_query::open_source,
        )),
    ])).unwrap();
    let cancellation = CancellationToken::new();
    let context = QueryContext::hosted(catalog, QueryHost::detached(), Observation::unobserved(), ReadSettings::at(
        first.system_time, "UTC", rtdb_value::labels::ReaderScope::Unrestricted,
        rtdb_query::DeliveryGuard::Judged(Arc::new(WriterRelease(Arc::clone(&database)))),
    ), Arc::clone(&cell.memory), QueryOptions::default(), &cancellation, &cancellation).unwrap();
    clock.advance_to(2_000_000);
    let second = database.transact(write(2, "after", None).into()).await.unwrap();
    let request = Changes {
        tables: BTreeSet::from([TableRef::new("public", "notes")]),
        after: Some(first.basis), until: Some(second.basis), order: ChangeOrder::Ascending,
        images: ChangeImages::Both, limit: 1, wait: Duration::ZERO,
    };
    let storage = database.files().with_read_context_source(&context.read_context_source());
    let (resume, pending) = tokio::sync::oneshot::channel();
    let page = context.materialize(async move {
        pending.await.unwrap();
        database.changes_with_storage(request, &storage, &ReaderScope::Unrestricted, &cancellation).await
    });
    tokio::pin!(page);
    assert!(futures::poll!(page.as_mut()).is_pending());
    clock.advance_to(3_000_000);
    let clamped = writer.raise_floor(second.basis.position()).await.unwrap();
    assert_eq!(clamped.raised_to, first.basis.position());
    assert_eq!(clamped.clamp.unwrap().holder, FloorHolder::PinnedCut);

    resume.send(()).unwrap();
    let (page, delivery) = page.await.unwrap();
    assert_eq!(page.through, second.basis);
    assert_eq!(page.groups.len(), 1);
    let egress = StreamEgress::default();
    let grant = UnjudgedGrant::new(delivery.grant().await.unwrap()).judged().unwrap();
    egress.admit(grant, rtdb_auth::AnswerRelease::for_configured_read(), None).unwrap();
    clock.advance_to(4_000_000);
    let raised = writer.raise_floor(second.basis.position()).await.unwrap();
    assert_eq!(raised.raised_to, second.basis.position());
    assert!(raised.clamp.is_none());
}

#[tokio::test]
async fn a_historical_read_is_served_from_the_history_floor_on_and_refused_below_it() {
    let (cell, clock, writer, seat) = clocked_writer().await;
    let now = || clock.now();
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    clock.advance_to(20);
    let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
    clock.advance_to(30);
    writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
    seat.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let floor = seat.maintenance().history_floor().await.unwrap();
    assert!(first.system_time < floor && floor <= second.system_time, "the state that stood as the window opened is kept");
    clock.advance_to(40);

    let view = writer.query().admit(ReadSelector::exact(second.basis), now(), &cancellation).await.unwrap();
    assert_eq!(view.cut().basis, second.basis);
    assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
    let exact = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.err().unwrap();
    assert_eq!(exact.code, rtdb_fold_persisted::errors::CUT_RETIRED);
    assert_eq!(exact.context["position"], first.basis.position());
    let version_floor = exact.context["floor"].as_u64().unwrap();
    assert!(first.basis.position() < version_floor && version_floor <= second.basis.position());

    let as_of = writer.query().admit(ReadSelector::as_of(first.system_time), now(), &cancellation).await.err().unwrap();
    assert_eq!(as_of.code.name, rtdb_value::error::HISTORY_WINDOW);
    assert_eq!(as_of.context["earliest-system-time"], floor.0);
}

#[tokio::test]
async fn a_read_six_days_back_is_served_under_the_default_seven_day_window() {
    let (cell, clock, writer, seat) = clocked_writer().await;
    let now = || clock.now();
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let six_days = i64::try_from(Duration::from_secs(6 * 24 * 60 * 60).as_micros()).unwrap();
    clock.advance_to(first.system_time.0 + six_days);
    writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    assert!(seat.maintenance().history_floor().await.unwrap() <= first.system_time);

    for at in [ReadSelector::exact(first.basis), ReadSelector::as_of(first.system_time)] {
        let view = writer.query().admit(at, now(), &cancellation).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }
}

#[tokio::test]
async fn a_later_page_below_a_raised_history_floor_is_refused_as_a_fresh_read_is() {
    let (_cell, clock, writer, seat) = clocked_writer().await;
    let now = || clock.now();
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();

    let opened = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.unwrap();
    let page = rtdb_value::coord::PageToken {
        basis: opened.cut().basis, clock: first.system_time, offset: 1, request: [7; 32], erasure: opened.erasure_fingerprint(),
        sent: [0; 32],
    };
    clock.advance_to(20);
    writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
    clock.advance_to(30);
    writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
    seat.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    assert!(seat.maintenance().history_floor().await.unwrap() > first.system_time);

    let refused = writer.query().admit(ReadSelector::exact(page.basis), now(), &cancellation).await.err().unwrap();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::CUT_RETIRED);
    assert_eq!(refused.context["position"], page.basis.position());
    assert!(refused.context["floor"].as_u64().unwrap() > page.basis.position());
}

#[tokio::test]
async fn a_historical_read_across_a_definition_change_is_served_at_its_cut() {
    let (cell, clock, writer, _) = clocked_writer().await;
    let now = || clock.now();
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    clock.advance_to(20);
    let mut altered = write(2, "declaration", None);
    altered.then = CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
    }.into();
    assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
    clock.advance_to(30);
    writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
    clock.advance_to(40);

    for at in [ReadSelector::exact(first.basis), ReadSelector::as_of(first.system_time)] {
        let view = writer.query().admit(at, now(), &cancellation).await.unwrap();
        assert_eq!(view.cut().basis, first.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }
}

/// A read as of a time says that it holds every commit up to that time. A deposed writer says so only for a time that its
/// last commit settles.
#[tokio::test]
async fn a_read_as_of_a_time_is_never_served_short() {
    let (cell, clock, writer, _seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    clock.advance_to(30);
    let past = first.system_time;
    let later = Timestamp(past.0 + 5);
    let ahead = Timestamp(31);
    // The writer confirms that nothing followed the last commit. No one can say so of a time to come.
    for time in [past, later] {
        let read = writer.query().admit(ReadSelector::as_of(time), clock.now(), &cancellation).await.unwrap();
        assert_eq!(read.cut().basis, first.basis);
    }
    let refused = writer.query().admit(ReadSelector::as_of(ahead), clock.now(), &cancellation).await.err().unwrap();
    assert_eq!(refused.code, rtdb_fold_persisted::errors::BASIS_AHEAD);

    let _successor = Seat::new(cell.writer(Uuid::from_u128(1), 2).await);
    let settled = writer.query().admit(ReadSelector::as_of(past), clock.now(), &cancellation).await.unwrap();
    assert_eq!(settled.cut().basis, first.basis);
    let refused = writer.query().admit(ReadSelector::as_of(later), clock.now(), &cancellation).await.err().unwrap();
    assert_eq!(refused.code, rtdb_database::errors::DATABASE_NOT_HELD);
}

fn single(key: u8, op: impl Into<Effects>) -> GuardedWrite {
    GuardedWrite { then: op.into(), ..write(key, "", None) }
}

/// The read `reply` admits at `at`, whose statements each open the tables they scan.
async fn admit_from(writer: &Attachment, reply: Arc<CapturedHead>, at: ReadSelector) -> Result<HeldRead> {
    rtdb_database::read_capture::admit(&reply, writer.placed().files(), at).await.map(HeldRead::from)
}

/// The mirrored head a quiet writer serves `at` from, then the confirmed head.
async fn both_heads(writer: &Attachment, at: ReadSelector) -> [Arc<CapturedHead>; 2] {
    let mirrored = writer.placed().handle().mirrored_head(at).await.unwrap().expect("a quiet writer's mirror covers the basis");
    [Arc::new(mirrored.unmasked()), Arc::new(writer.placed().handle().coalesced_head().await.unwrap().unmasked())]
}

#[tokio::test]
async fn a_quiet_writer_serves_exact_and_at_least_reads_from_its_mirrored_head_and_nothing_else() {
    let (_cell, _clock, writer, _) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    let ahead = Basis::new(first.basis.database_id(), first.basis.position() + 1);
    for at in [ReadSelector::latest(), ReadSelector::linearizable(), ReadSelector::as_of(first.system_time), ReadSelector::exact(ahead), ReadSelector::at_least(ahead)] {
        assert!(writer.placed().handle().mirrored_head(at).await.unwrap().is_none(), "{at:?}");
    }
    let [mirrored, confirmed] = both_heads(&writer, ReadSelector::at_least(first.basis)).await;
    assert_eq!(mirrored.cut(), confirmed.cut());
}

#[tokio::test]
async fn both_heads_refuse_a_cut_below_the_history_floor_and_serve_one_above_it() {
    let (cell, clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    clock.advance_to(20);
    let second = writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();
    clock.advance_to(30);
    writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();
    seat.maintenance().set_history_window(Duration::from_micros(5)).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();

    for reply in both_heads(&writer, ReadSelector::exact(first.basis)).await {
        let refused = admit_from(&writer, reply, ReadSelector::exact(first.basis)).await.err().unwrap();
        assert_eq!(refused.code.name, "rtdb/history-window");
    }
    for reply in both_heads(&writer, ReadSelector::exact(second.basis)).await {
        let view = admit_from(&writer, reply, ReadSelector::exact(second.basis)).await.unwrap();
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("two".into())]);
    }
}

#[tokio::test]
async fn a_table_defined_again_shows_no_row_of_the_dropped_one_to_sql_or_the_native_feed() {
    use rtdb_tx::transact::Declaration;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let (cell, clock, writer, _seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let declare = |key, change| single(key, CatalogEffect::Declare { table: TableRef::new("public", "notes"), change });
    let transact = async |now, write: GuardedWrite| {
        clock.advance_to(now);
        let receipt = writer.write().transact(write.into(), &cancellation).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        receipt.basis
    };
    let read = async |at| titles(writer.query().admit(at, clock.now(), &cancellation).await.unwrap(), &cell).await;
    let text = |title: &str| Value::Utf8(title.into());

    transact(20, note(1, 1, "old")).await;
    let before = transact(30, note(2, 2, "gone")).await;
    transact(40, declare(3, Declaration::Drop)).await;
    assert!(read(latest()).await.is_empty(), "a dropped table shows no row");
    let columns = StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("title".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]);
    let defined = transact(50, declare(4, Declaration::Schema(columns))).await;
    assert!(read(latest()).await.is_empty(), "a table defined again starts empty");
    let written = transact(60, note(5, 1, "new")).await;
    assert_eq!(read(latest()).await, vec![text("new")]);
    let mut kept = read(ReadSelector::exact(before)).await;
    kept.sort_by_key(|title| format!("{title:?}"));
    assert_eq!(kept, vec![text("gone"), text("old")], "a read from before the drop still shows its rows");

    let page = writer.feed().changes(Changes {
        tables: BTreeSet::new(), after: Some(defined), until: Some(written),
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait: Duration::ZERO,
    }, &cancellation).await.unwrap();
    let [group] = page.groups.as_slice() else { panic!("one commit") };
    let [opened] = group.rows.as_slice() else { panic!("the put replaces no row of the dropped table") };
    assert!(matches!(opened.kind, ChangeKind::Opened) && opened.before.is_none());
}

/// A drop writes no row, so no group shows it. The follower is refused once with the name of the table and the version, and
/// goes on from the cut of its next read.
#[tokio::test]
async fn a_drop_ends_the_native_feed_of_its_table_once_and_wakes_a_waiting_follower() {
    use rtdb_tx::transact::Declaration;
    use rtdb_value::logical::{LogicalType, ScalarType};

    let (_cell, clock, writer, _seat) = clocked_writer().await;
    let writer = Arc::new(writer);
    let cancellation = CancellationToken::new();
    let notes = TableRef::new("public", "notes");
    let declare = |change| CatalogEffect::Declare { table: notes.clone(), change };
    let columns = || Declaration::Schema(StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("title".into(), LogicalType::Scalar(ScalarType::Utf8)),
    ]));
    let transact = async |now, write: GuardedWrite| {
        clock.advance_to(now);
        let receipt = writer.write().transact(write.into(), &cancellation).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        receipt.basis
    };
    let request = |tables: &[&TableRef], after: Option<Basis>, wait| Changes {
        tables: tables.iter().map(|table| (*table).clone()).collect(), after, until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait,
    };
    let follow = async |tables: &[&TableRef], after| writer.feed().changes(request(tables, after, Duration::ZERO), &cancellation).await;
    let refused = |answer: Result<rtdb_database::feeds::ChangePage>, at: Basis| {
        let error = answer.err().expect("the drop ends the feed");
        assert_eq!(error.code, rtdb_database::errors::CURSOR_EXPIRED);
        assert_eq!(error, rtdb_database::feeds::table_dropped(Some(&notes), at.position()));
    };
    let other = TableRef::new("public", "other");

    let held = transact(20, note(1, 1, "old")).await;
    let waiting = tokio::spawn({
        let (writer, cancel, request) = (Arc::clone(&writer), cancellation.clone(), request(&[&notes], Some(held), Duration::from_secs(30)));
        async move { writer.feed().changes(request, &cancel).await }
    });
    tokio::task::yield_now().await;
    let dropped = transact(30, single(2, declare(Declaration::Drop))).await;
    let woken = tokio::time::timeout(Duration::from_secs(10), waiting).await.expect("the drop wakes the follower").unwrap();
    refused(woken, dropped);
    refused(follow(&[], Some(held)).await, dropped);
    refused(follow(&[&notes, &other], Some(held)).await, dropped);
    assert!(follow(&[&other], Some(held)).await.unwrap().groups.is_empty(), "the drop of a table that nobody asked for says nothing");
    assert!(follow(&[&notes], Some(dropped)).await.unwrap().groups.is_empty(), "a read at the drop has no row of the table");

    let page = follow(&[&notes], None).await.unwrap();
    assert_eq!((page.groups.len(), page.through, page.coverage.reach()), (1, held, Reach::More), "the page ends before the drop");
    refused(follow(&[&notes], Some(page.through)).await, dropped);

    transact(40, single(3, declare(columns()))).await;
    let again = transact(50, note(4, 1, "new")).await;
    assert_eq!(follow(&[&notes], Some(dropped)).await.unwrap().groups.len(), 1, "a new definition ends nothing");

    let both = vec![declare(Declaration::Drop), declare(columns())];
    let replaced = transact(60, single(5, both)).await;
    refused(follow(&[&notes], Some(again)).await, replaced);
    refused(follow(&[&notes], Some(held)).await, dropped);
    assert!(follow(&[&notes], Some(replaced)).await.unwrap().groups.is_empty());

    let listed = writer.feed().changes(Changes {
        order: ChangeOrder::Descending, ..request(&[&notes], Some(Basis::new(held.database_id(), 0)), Duration::ZERO)
    }, &cancellation).await.unwrap();
    assert_eq!(listed.groups.len(), 2, "a list from the newest group on keeps no copy");
}

/// A drop of a table with labels has a number in every label scope, so the scope is told once and goes on from its next read.
#[tokio::test]
async fn a_drop_of_a_table_with_labels_ends_the_feed_of_every_label_scope_once() {
    use rtdb_tx::transact::Declaration;
    use rtdb_value::{labels::LabelScope, logical::{LogicalType, ScalarType}};

    let (_cell, clock, writer, _seat) = clocked_writer().await;
    let writer = Arc::new(writer);
    let cancel = CancellationToken::new();
    let (notes, plain) = (TableRef::new("public", "notes"), TableRef::new("public", "plain"));
    let transact = async |now, write: GuardedWrite| {
        clock.advance_to(now);
        let receipt = writer.write().transact(write.into(), &cancel).await.unwrap();
        assert_eq!(receipt.outcome, Outcome::Then);
        receipt.basis
    };
    let declare = |table: &TableRef, change| CatalogEffect::Declare { table: table.clone(), change };
    let columns = || Declaration::Schema(StructFields::from([
        ("_id".into(), LogicalType::Scalar(ScalarType::I64)), ("title".into(), LogicalType::Scalar(ScalarType::Utf8)),
        ("label".into(), LogicalType::Scalar(ScalarType::Binary)),
    ]));
    let labelled = |key, label, id| {
        let mut submission = write(key, "row", None);
        let RowEffect::Put { rows, .. } = &mut submission.then.rows[0] else { unreachable!() };
        rows[0].id = EntityId::Integer(id);
        rows[0].valid = Some(Interval::ALL.into());
        rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![label])));
        submission
    };
    let scope = |label| ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![label]]), write: BTreeSet::from([vec![label]]) },
        receipt_namespace: [7; 32], hold: None,
    };
    let database = transact(10, single(1, declare(&notes, fixtures::fold::label_visibility("label")))).await.database_id();
    let request = |tables: &[&TableRef], scope: &ServingScope, after: u64, wait| Changes {
        tables: tables.iter().map(|table| (*table).clone()).collect(),
        after: Some(Basis::new(scope.labels.main_read_database_id(database), after)), until: None,
        order: ChangeOrder::Ascending, images: ChangeImages::Both, limit: 8, wait,
    };
    let follow = async |tables: &[&TableRef], label, after| {
        let scope = scope(label);
        writer.feed().changes_scoped(request(tables, &scope, after, Duration::ZERO), &scope, &cancel).await.map(|page| page.page)
    };
    let refused = |answer: Result<rtdb_database::feeds::ChangePage>, table: Option<&TableRef>, number| {
        assert_eq!(answer.err().expect("the drop ends the feed"), rtdb_database::feeds::table_dropped(table, number));
    };

    transact(20, labelled(2, 1, 1)).await;
    transact(30, single(3, declare(&plain, columns()))).await;
    transact(40, single(4, declare(&plain, Declaration::Drop))).await;
    let quiet = follow(&[], 1, 1).await.unwrap();
    assert_eq!((quiet.groups.len(), quiet.through.position()), (0, 1), "a table without labels gave the scope no row");

    let waiting = tokio::spawn({
        let (writer, cancel, scope) = (Arc::clone(&writer), cancel.clone(), scope(1));
        let request = request(&[], &scope, 1, Duration::from_secs(30));
        async move { writer.feed().changes_scoped(request, &scope, &cancel).await.map(|page| page.page) }
    });
    tokio::task::yield_now().await;
    let dropped = transact(50, single(5, declare(&notes, Declaration::Drop))).await;
    refused(tokio::time::timeout(Duration::from_secs(10), waiting).await.expect("the drop wakes the follower").unwrap(), None, 2);
    refused(follow(&[&notes], 1, 1).await, Some(&notes), 2);
    assert!(follow(&[&plain], 1, 1).await.unwrap().groups.is_empty(), "a request for another table is not ended");
    let read = writer.query().query_scoped(ReadSelector::linearizable(), Some(Timestamp(51)), Timestamp(51), &scope(1), &cancel).await.unwrap();
    assert_eq!(read.cut.basis.position(), 2, "the next read lies at the drop");
    assert!(follow(&[], 1, 2).await.unwrap().groups.is_empty(), "the follower does not meet the drop again");
    assert!(follow(&[], 2, 0).await.unwrap().groups.is_empty(), "a reader from the start was given no row before the drop");
    let first = follow(&[], 1, 0).await.unwrap();
    assert_eq!((first.groups.len(), first.through.position(), first.coverage.reach()), (1, 1, Reach::More));

    let closed = Changes { after: Some(Basis::new(database, dropped.position() - 1)), ..request(&[], &scope(1), 1, Duration::ZERO) };
    let unscoped = writer.feed().changes(closed, &cancel).await;
    refused(unscoped, Some(&notes), dropped.position());

    transact(60, single(6, declare(&notes, columns()))).await;
    transact(70, labelled(7, 1, 2)).await;
    assert_eq!(follow(&[], 1, 2).await.unwrap().through.position(), 3);
    transact(80, single(8, vec![declare(&notes, Declaration::Drop), declare(&notes, columns())])).await;
    refused(follow(&[], 1, 3).await, None, 4);
    assert!(follow(&[], 1, 4).await.unwrap().groups.is_empty());
}

#[tokio::test]
async fn both_heads_serve_an_old_cut_under_the_definition_in_force_there() {
    let (cell, clock, writer, _) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    clock.advance_to(20);
    let altered = single(2, CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: rtdb_tx::transact::Declaration::Ttl(Some(3_600_000_000)),
    });
    assert_eq!(writer.write().transact(altered.into(), &cancellation).await.unwrap().outcome, Outcome::Then);
    clock.advance_to(30);
    writer.write().transact(write(3, "three", None).into(), &cancellation).await.unwrap();

    for reply in both_heads(&writer, ReadSelector::exact(first.basis)).await {
        let view = admit_from(&writer, reply, ReadSelector::exact(first.basis)).await.unwrap();
        assert_eq!(view.cut().basis, first.basis);
        assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
    }
}

fn note(key: u8, id: i64, title: &str) -> GuardedWrite {
    let mut transact = write(key, title, None);
    if let RowEffect::Put { rows, .. } = &mut transact.then.rows[0] { rows[0].id = EntityId::Integer(id); }
    transact
}

fn erase_note(key: u8, id: i64) -> GuardedWrite {
    single(key, RowEffect::Erase { table: TableRef::new("public", "notes"), ids: vec![EntityId::Integer(id)], permit_digest: None })
}

async fn notes_tainted(seat: &Seat) -> bool {
    seat.handle().coalesced_head().await.unwrap();
    let reply = seat.maintenance().applied_head().await.unwrap();
    reply.catalog().tries(&TableRef::new("public", "notes")).await.unwrap().files().iter().any(|file| file.tainted)
}

/// Runs, in this process, every compaction the writer's newest root offers, which includes the erasure rewrite.
async fn rewrite_erasures(cell: &HostedCell, id: Uuid, seat: &Seat) {
    let dispatcher = fixtures::jobs::without_workers(cell.jobs());
    let maintenance = seat.maintenance();
    maintenance.retained_root(None).await.unwrap();
    let root = maintenance.job_root().await.unwrap().unwrap();
    for request in cell.jobs().compaction_requests(id, root).await.unwrap() {
        if let Some(reply @ rtdb_maintenance::jobs::JobReply::Built(_)) = dispatcher.dispatch(request.clone()).await.unwrap() {
            maintenance.accept_job(request, reply).await.unwrap();
        }
    }
}

/// A writer that flushed rows 1 ("erased") and 2 ("kept") into a file and then erased row 1, which that file still
/// holds: the basis of the first write and of the erase.
async fn erased_in_a_flushed_file() -> (HostedCell, Uuid, Attachment, Basis, Basis, Seat) {
    let (cell, _clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let written = writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap().basis;
    writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    cell.pass_writes();
    let erased = writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap().basis;
    assert!(notes_tainted(&seat).await, "the flushed file still holds the erased row");
    (cell, Uuid::from_u128(1), writer, written, erased, seat)
}

#[tokio::test]
async fn a_head_read_masks_an_erased_row_its_unrewritten_file_still_holds() {
    let (cell, _, writer, _, _, _) = erased_in_a_flushed_file().await;
    let view = writer.query().admit(latest(), Timestamp(10), &CancellationToken::new()).await.unwrap();
    assert_eq!(titles(view, &cell).await, vec![Value::Utf8("kept".into())]);
}

#[tokio::test]
async fn an_exact_read_at_or_after_an_erase_masks_the_row_its_unrewritten_file_still_holds() {
    let (cell, _, writer, _, erased, _) = erased_in_a_flushed_file().await;
    let later = writer.write().transact(note(4, 3, "later").into(), &CancellationToken::new()).await.unwrap().basis;
    for basis in [erased, later] {
        for reply in both_heads(&writer, ReadSelector::exact(basis)).await {
            let view = admit_from(&writer, reply, ReadSelector::exact(basis)).await.unwrap();
            let read = titles(view, &cell).await;
            assert!(!read.contains(&Value::Utf8("erased".into())), "{basis:?}: {read:?}");
            assert!(read.contains(&Value::Utf8("kept".into())), "{basis:?}: {read:?}");
        }
    }
}

#[tokio::test]
async fn a_read_before_an_erase_reads_the_row_absent_before_its_rewrite() {
    let (cell, _, writer, written, _, seat) = erased_in_a_flushed_file().await;
    for reply in both_heads(&writer, ReadSelector::exact(written)).await {
        let view = admit_from(&writer, reply, ReadSelector::exact(written)).await.unwrap();
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
    }
    assert!(notes_tainted(&seat).await, "the rewrite has not run");
}

#[tokio::test]
async fn a_read_before_an_erase_its_masks_do_not_hold_is_refused_while_a_file_holds_the_row() {
    let (_cell, _, writer, written, _, seat) = erased_in_a_flushed_file().await;
    let head = writer.placed().handle().coalesced_head().await.unwrap().unmasked();
    let notes = [TableRef::new("public", "notes")];
    let below = rtdb_database::read_capture::exact(&head, writer.placed().files(), written).await.unwrap().timed().unwrap();
    head.read(below, &notes).await.unwrap();
    let unread = fixtures::lineage::without_lineage_erasures(seat.maintenance().applied_head().await.unwrap());
    assert_eq!(unread.read(below, &notes).await.unwrap_err().code.name, "rtdb/erased-since-basis");
    unread.read(unread.cut(), &notes).await.unwrap();
}

#[tokio::test]
async fn a_continuation_resumed_after_an_erase_is_refused_before_it_reads_a_row() {
    let (cell, clock, writer, _seat) = clocked_writer().await;
    let now = || clock.now();
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    let first = writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    let opened = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.unwrap();
    let sealed = opened.erasure_fingerprint();

    writer.write().transact(note(3, 3, "later").into(), &cancellation).await.unwrap();
    let unerased = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.unwrap();
    unerased.require_erasure(sealed).expect("a write that erases nothing leaves the continuation's basis intact");

    cell.pass_writes();
    writer.write().transact(erase_note(4, 1).into(), &cancellation).await.unwrap();
    let resumed = writer.query().admit(ReadSelector::exact(first.basis), now(), &cancellation).await.unwrap();
    assert_ne!(resumed.erasure_fingerprint(), sealed);
    let refused = resumed.require_erasure(sealed).unwrap_err();
    assert_eq!((refused.code.name, refused.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy));
    resumed.require_erasure(resumed.erasure_fingerprint()).expect("a query re-opened after the erase pages under it");
}

#[tokio::test]
async fn a_held_prefix_survives_correction_but_rewrite_cannot_renew_its_delivery() {
    let (cell, clock, writer, seat) = clocked_writer().await;
    let cancel = CancellationToken::new();
    let first = writer.write().transact(note(1, 1, "original").into(), &cancel).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let held = writer.query().admit(ReadSelector::exact(first.basis), clock.now(), &cancel).await.unwrap();
    let basis = InflightBasis::of(&held);
    clock.advance_to(20);
    writer.write().transact(note(2, 1, "corrected").into(), &cancel).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    assert_eq!(titles(held.clone(), &cell).await, vec![Value::Utf8("original".into())]);
    writer.placed().check_erased_since(&basis, &cancel).await.unwrap();
    let latest = writer.query().admit(latest(), clock.now(), &cancel).await.unwrap();
    assert_eq!(titles(latest, &cell).await, vec![Value::Utf8("corrected".into())]);

    cell.pass_writes();
    let erased = writer.write().transact(erase_note(3, 1).into(), &cancel).await.unwrap();
    rewrite_erasures(&cell, Uuid::from_u128(1), &seat).await;
    let cutoff = fixtures::lineage::erase_serve_cutoff(erased.system_time);
    cell.set_keeper_interval(cutoff.0 - 1, cutoff.0);
    assert_eq!(writer.placed().check_erased_since(&basis, &cancel).await.unwrap_err().code.name,
        "rtdb/erased-since-basis");
    drop(held);
    let reopened = writer.query().admit(ReadSelector::exact(first.basis), clock.now(), &cancel).await.unwrap();
    assert!(titles(reopened, &cell).await.is_empty());
}

#[tokio::test]
async fn a_stream_crossing_an_erases_in_flight_deadline_is_refused_and_then_re_bases() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    let streaming = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    let basis = InflightBasis::of(&streaming);
    writer.placed().check_erased_since(&basis, &cancellation).await.unwrap();

    cell.pass_writes();
    let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
    let deadline = fixtures::lineage::erase_deadline(t_e);
    let cutoff = fixtures::lineage::erase_serve_cutoff(t_e);
    cell.set_keeper_interval(cutoff.0 - 2, cutoff.0 - 1);
    writer.placed().check_erased_since(&basis, &cancellation).await.expect("a read witnessed wholly before the cutoff is served");
    cell.set_keeper_interval(cutoff.0 - 1, cutoff.0);
    let refused = writer.placed().check_erased_since(&basis, &cancellation).await.unwrap_err();
    assert_eq!((refused.code.name, refused.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy),
        "a witness whose lower bound is before the cutoff but whose upper bound reaches it is refused");
    cell.set_keeper_interval(deadline.0 - 2, deadline.0 - 1);
    let inside_margin = writer.placed().check_erased_since(&basis, &cancellation).await.unwrap_err();
    assert_eq!((inside_margin.code.name, inside_margin.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy),
        "a witness inside the delivery margin before the deadline is refused");

    let rebased = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    writer.placed().check_erased_since(&InflightBasis::of(&rebased), &cancellation).await
        .expect("a stream re-based past the erase holds it");
    assert_eq!(titles(rebased, &cell).await, Vec::<Value>::new());
}

#[tokio::test]
async fn a_read_of_a_transactions_own_writes_is_held_to_the_in_flight_bound_of_the_snapshot_it_opened_at() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    let opened = writer.query().write_read(&cancellation).await.unwrap();
    let predecessor = opened.tx_basis().unwrap();
    let own = rtdb_value::position::TransactionKey { tx_id: rtdb_value::position::TxId(predecessor.tx_id.0 + 1), system_time: Timestamp(predecessor.system_time.0 + 1) };
    let basis = InflightBasis::of(&fixtures::fold::with_own_writes(opened.engine_read(), own, &cell.memory));

    cell.pass_writes();
    let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;
    let cutoff = fixtures::lineage::erase_serve_cutoff(t_e);
    cell.set_keeper_interval(cutoff.0 - 2, cutoff.0 - 1);
    writer.placed().check_erased_since(&basis, &cancellation).await.expect("a transaction read witnessed before the cutoff is served");
    cell.set_keeper_interval(cutoff.0 - 1, cutoff.0);
    let refused = writer.placed().check_erased_since(&basis, &cancellation).await.unwrap_err();
    assert_eq!((refused.code.name, refused.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy));
}

#[tokio::test]
async fn an_erase_is_held_to_the_in_flight_bound_it_recorded_after_the_cell_raises_it() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    let streaming = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    let basis = InflightBasis::of(&streaming);
    cell.pass_writes();
    let t_e = writer.write().transact(erase_note(2, 1).into(), &cancellation).await.unwrap().system_time;

    let raised = cell.with_erase_inflight(fixtures::lineage::widest_erase_inflight());
    let failed_over = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(raised.writer(id, 2).await)), Arc::clone(&cell.memory)));
    let recorded = fixtures::lineage::erase_serve_cutoff(t_e);
    cell.set_keeper_interval(recorded.0 - 2, recorded.0 - 1);
    failed_over.placed().check_erased_since(&basis, &cancellation).await.expect("work within the recorded bound is served");
    cell.set_keeper_interval(recorded.0 - 1, recorded.0);
    let refused = failed_over.placed().check_erased_since(&basis, &cancellation).await.unwrap_err();
    assert_eq!((refused.code.name, refused.category()), ("rtdb/erased-since-basis", AnomalyCategory::Busy),
        "a later raise of the cell's bound does not extend an erase recorded before it");
}

/// Every title a change page over all of `driver`'s history shows, in its before and after images.
async fn imaged_titles(driver: &Attachment) -> Result<Vec<Value>> {
    let request = Changes {
        tables: BTreeSet::new(), after: None, until: None, order: ChangeOrder::Ascending,
        images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
    };
    let page = driver.feed().changes(request, &CancellationToken::new()).await?;
    Ok(page.groups.iter().flat_map(|group| &group.rows)
        .flat_map(|row| row.before.iter().chain(&row.after))
        .filter_map(|image| image.get("title").cloned())
        .collect())
}

#[tokio::test]
async fn a_change_page_shows_no_image_of_an_erased_row() {
    let (cell, _clock, writer, _) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
    writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    cell.pass_writes();
    writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
    assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
}

#[tokio::test]
async fn a_change_page_from_before_an_erase_shows_no_image_of_the_row_before_its_rewrite() {
    let (_cell, _, writer, _, _, seat) = erased_in_a_flushed_file().await;
    assert_eq!(imaged_titles(&writer).await.unwrap(), vec![Value::Utf8("kept".into())]);
    assert!(notes_tainted(&seat).await, "the rewrite has not run");
}

#[tokio::test]
async fn a_fork_childs_read_from_before_its_parents_erase_reads_the_row_absent() {
    let (cell, clock, parent, seat) = clocked_writer().await;
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancellation = CancellationToken::new();
    let shared = parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap().basis;
    parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let child = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(child_id, 1).await)), Arc::clone(&cell.memory)));
    clock.advance_to(20);
    let own = child.write().transact(note(3, 3, "own").into(), &cancellation).await.unwrap().basis;

    clock.advance_to(30);
    cell.pass_writes();
    parent.placed().handle().transact(erase_note(4, 1).into()).await.unwrap();
    cell.past_lease();
    child.write().transact(note(5, 4, "later").into(), &cancellation).await.unwrap();
    child.placed().handle().coalesced_head().await.unwrap();
    for reply in both_heads(&child, ReadSelector::exact(own)).await {
        let view = admit_from(&child, reply, ReadSelector::exact(own)).await.unwrap();
        let mut read = titles(view, &cell).await;
        read.sort_by_key(|title| format!("{title:?}"));
        assert_eq!(read, vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
    }
    let before_fork = Basis::new(own.database_id(), shared.position());
    for reply in both_heads(&child, ReadSelector::exact(before_fork)).await {
        let view = admit_from(&child, reply, ReadSelector::exact(before_fork)).await.unwrap();
        assert_eq!(titles(view, &cell).await, Vec::<Value>::new(), "the parent's row, as of the write that put it");
    }
    let imaged = imaged_titles(&child).await.unwrap();
    assert!(!imaged.contains(&Value::Utf8("pii".into())), "{imaged:?}");
}

#[tokio::test]
async fn a_fork_childs_change_page_shows_no_image_of_a_row_its_parent_erased_after_the_fork() {
    let (cell, clock, parent, seat) = clocked_writer().await;
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancellation = CancellationToken::new();
    parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let child = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(child_id, 1).await)), Arc::clone(&cell.memory)));
    clock.advance_to(20);
    child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap();
    let pii = Value::Utf8("pii".into());
    assert!(imaged_titles(&child).await.unwrap().contains(&pii), "the child's own row before the erase");

    clock.advance_to(30);
    cell.pass_writes();
    parent.placed().handle().transact(erase_note(3, 1).into()).await.unwrap();
    cell.past_lease();
    let titles = imaged_titles(&child).await.unwrap();
    assert!(!titles.contains(&pii), "{titles:?}");
}

#[tokio::test]
async fn a_fork_childs_mirror_reads_a_row_its_parent_erased_after_the_fork_as_absent() {
    let (cell, clock, parent, seat) = clocked_writer().await;
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancellation = CancellationToken::new();
    parent.write().transact(note(1, 2, "kept").into(), &cancellation).await.unwrap();
    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let child = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(child_id, 1).await)), Arc::clone(&cell.memory)));
    clock.advance_to(20);
    let written = child.write().transact(note(2, 1, "pii").into(), &cancellation).await.unwrap().basis;
    let mirrored = child.placed().handle().mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("a quiet writer's mirror covers the basis");
    let view = admit_from(&child, Arc::new(mirrored.unmasked()), ReadSelector::exact(written)).await.unwrap();
    assert!(titles(view, &cell).await.contains(&Value::Utf8("pii".into())));

    clock.advance_to(30);
    cell.pass_writes();
    parent.placed().handle().transact(erase_note(3, 1).into()).await.unwrap();
    cell.past_lease();
    assert!(child.placed().handle().mirrored_head(ReadSelector::exact(written)).await.unwrap().is_none(), "the parent's erase counts as masking past the mirror");
    let view = child.query().admit(ReadSelector::exact(written), Timestamp(30), &cancellation).await.unwrap();
    assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
    let mirrored = child.placed().handle().mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("the confirmed read refreshed the mirror's ledgers");
    let view = admit_from(&child, Arc::new(mirrored.unmasked()), ReadSelector::exact(written)).await.unwrap();
    assert!(!titles(view, &cell).await.contains(&Value::Utf8("pii".into())));
}

/// A parent and its fork child, whose leases on the parent's masking mark start half a key lease after its leases on
/// the keys of the rows it inherits: the child reads the rows, then re-reads the parent's mark afresh with a flush.
async fn a_child_whose_key_leases_end_before_its_mark_lease()
    -> (HostedCell, Attachment, Attachment) {
    use rtdb_unit_store::keyrings::L_KEY;
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    cell.create(parent_id).await;
    let parent_seat = Seat::new(cell.writer(parent_id, 1).await);
    let parent = Attachment::new(HostedDatabase::new(Arc::clone(parent_seat.handle()), Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    parent.write().transact(note(1, 1, "pii").into(), &cancellation).await.unwrap();
    parent.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    let (at, root) = parent_seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let child_seat = Seat::new(cell.writer(child_id, 1).await);
    let child = Attachment::new(HostedDatabase::new(Arc::clone(child_seat.handle()), Arc::clone(&cell.memory)));
    child.write().transact(note(4, 3, "own").into(), &cancellation).await.unwrap();
    let view = child.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    assert_eq!(opened_titles(view, &cell).await.unwrap().len(), 3, "the child leases the keys of every row it reads");
    cell.advance_lease(L_KEY / 2);
    child_seat.maintenance().retained_root(None).await.unwrap();
    (cell, parent, child)
}

/// The titles `view` reads through a buffer pool of its own.
async fn opened_titles(view: HeldRead, cell: &HostedCell) -> Result<Vec<Value>> {
    let cut = view.cut();
    let snapshot = DatabaseSnapshot::admitted(view.into_admitted(), cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source)?;
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)]))?;
    let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.recorded_time.unwrap(), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new())?;
    let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
    let mut values = Vec::new();
    while let Some(result) = rows.next_batch().await? {
        let batch = result.as_record_batch();
        for index in 0..batch.num_rows() {
            values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
        }
    }
    values.sort_by_key(|title| format!("{title:?}"));
    Ok(values)
}

#[tokio::test]
async fn a_child_whose_key_lease_ends_before_its_mark_lease_reads_a_row_its_parent_erased_and_punctured_as_absent() {
    use rtdb_unit_store::keyrings::L_KEY;
    let (cell, parent, child) = a_child_whose_key_leases_end_before_its_mark_lease().await;
    let cancellation = CancellationToken::new();
    cell.pass_writes();
    parent.write().transact(erase_note(5, 1).into(), &cancellation).await.unwrap();
    let outcome = cell.collector().run_erasures(Uuid::from_u128(1)).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "the erase punctured the file the child inherits: {outcome:?}");
    cell.advance_lease(L_KEY / 2);
    let view = child.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    assert_eq!(opened_titles(view, &cell).await.unwrap(), vec![Value::Utf8("kept".into()), Value::Utf8("own".into())]);
}

/// Scans through a buffer pool of its own, so that no page an earlier read cached hides a deleted file.
async fn scanned_titles(view: HeldRead, cell: &HostedCell) -> Result<Vec<Value>> {
    let cut = view.cut();
    let snapshot = DatabaseSnapshot::admitted(view.into_admitted(), cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source)?;
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)]))?;
    let prepared = rtdb_sql::prepare_in("SELECT title FROM notes", &catalog, &Default::default(), &cell.memory)?;
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.recorded_time.unwrap(), "UTC", rtdb_value::labels::ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new())?;
    let mut rows = PreparedQuery::from_prepared(prepared, &cell.memory)?.execute(context, Vec::new()).await?;
    let mut values = Vec::new();
    while let Some(result) = rows.next_batch().await? {
        let batch = result.as_record_batch();
        for index in 0..batch.num_rows() {
            values.push(rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), index)?);
        }
    }
    Ok(values)
}

#[tokio::test]
async fn a_scan_whose_file_is_deleted_mid_read_restarts_on_the_newer_root_and_returns_the_exact_answer() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let cancellation = CancellationToken::new();
    let seat = Seat::new(cell.writer(id, 1).await);
    let writer = Attachment::new(HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory)));
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    cell.pass_writes();
    writer.write().transact(erase_note(3, 1).into(), &cancellation).await.unwrap();
    let mut stale = Some(writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap());
    let superseded = cell.stored_units().await;

    rewrite_erasures(&cell, id, &seat).await;
    cell.lose_units(&superseded).await;
    let mut attempts = 0;
    let mut restarts = rtdb_session::restart::ReadRestarts::default();
    let read = loop {
        attempts += 1;
        let view = match stale.take() {
            Some(view) => view,
            None => writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap(),
        };
        match scanned_titles(view, &cell).await {
            Err(error) => restarts.retry(error, rtdb_session::restart::Snapshot::Renewed).unwrap(),
            Ok(read) => break read,
        }
    };

    assert_eq!(read, vec![Value::Utf8("kept".into())], "the restarted read answers exactly, from the rewritten file");
    assert_eq!(attempts, 2, "the read on the superseded root lost its file and restarted once");
}

#[tokio::test]
async fn a_read_that_an_erase_overtakes_before_its_first_page_restarts_once_and_answers_from_the_newer_root() {
    let (cell, _clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let mut overtaken = Some(writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap());
    erase_and_puncture(&cell, &writer, 1).await;

    let mut attempts = 0;
    let mut restarts = rtdb_session::restart::ReadRestarts::default();
    let read = loop {
        attempts += 1;
        let view = match overtaken.take() {
            Some(view) => view,
            None => writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap(),
        };
        match scanned_titles(view, &cell).await {
            Err(error) => {
                assert_eq!(error.kind, Kind::Fault(rtdb_value::error::FaultKind::KeyLost));
                restarts.retry(error, rtdb_session::restart::Snapshot::Renewed).unwrap();
            }
            Ok(read) => break read,
        }
    };
    assert_eq!((read, attempts), (vec![Value::Utf8("kept".into())], 2));
}

#[tokio::test]
async fn a_transaction_whose_snapshot_an_erase_destroyed_loses_every_attempt_and_a_new_one_reads_on() {
    use rtdb_session::restart::{ReadRestarts, Snapshot};
    let (cell, _clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    writer.write().transact(note(1, 1, "erased").into(), &cancellation).await.unwrap();
    writer.write().transact(note(2, 2, "kept").into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    // Two reads of one root, as two attempts of a transaction that keeps its snapshot.
    let mut attempts = Vec::new();
    for _ in 0..2 { attempts.push(writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap()); }
    erase_and_puncture(&cell, &writer, 1).await;

    for kept in attempts {
        let lost = scanned_titles(kept, &cell).await.unwrap_err();
        assert_eq!(lost.kind, Kind::Fault(rtdb_value::error::FaultKind::KeyLost));
        let told = ReadRestarts::default().retry(lost, Snapshot::Kept).unwrap_err();
        assert_eq!(told.code.name, "rtdb.session/serialization-failure");
    }
    let renewed = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    assert_eq!(scanned_titles(renewed, &cell).await.unwrap(), [Value::Utf8("kept".into())]);
}

/// Erases note `id` and destroys the keys of the pages that held it, as every node sees it once its leases end.
async fn erase_and_puncture(cell: &HostedCell, writer: &Attachment, id: i64) {
    cell.pass_writes();
    writer.write().transact(erase_note(9, id).into(), &CancellationToken::new()).await.unwrap();
    let outcome = cell.collector().run_erasures(Uuid::from_u128(1)).await.unwrap().into_values().next().unwrap();
    assert!(outcome.punctured > 0, "{outcome:?}");
    cell.past_lease();
}

/// A read that has delivered the row of one table and has yet to read the notes 2 and 3, and the units of the notes. A union
/// pulls its second input only after its first one has ended, so no read-ahead of a scan reaches the notes before that.
async fn half_delivered() -> (HostedCell, Attachment, Seat, rtdb_session::ResultCursor, std::collections::BTreeSet<rtdb_blob::ObjectKey>) {
    let (cell, _clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let mut first = note(1, 1, "first");
    let RowEffect::Put { table, .. } = &mut first.then.rows[0] else { unreachable!() };
    *table = TableRef::new("public", "firsts");
    writer.write().transact(first.into(), &cancellation).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let before = cell.stored_units().await;
    for id in [2, 3] { writer.write().transact(note(id, i64::from(id), &format!("note {id}")).into(), &cancellation).await.unwrap(); }
    seat.maintenance().retained_root(None).await.unwrap();
    let unread = cell.stored_units().await.difference(&before).cloned().collect();
    let view = writer.query().admit(latest(), Timestamp(10), &cancellation).await.unwrap();
    let cut = view.cut();
    let snapshot = DatabaseSnapshot::admitted(view.into_admitted(), cell.storage().unshared_buffers(1 << 20), rtdb_query::open_source).unwrap();
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)])).unwrap();
    let prepared = rtdb_sql::prepare_in("SELECT title FROM firsts UNION ALL SELECT title FROM notes", &catalog, &Default::default(), &cell.memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), cut.recorded_time.unwrap(), "UTC", ReaderScope::Unrestricted,
        QueryOptions { batch_rows: 1, ..Default::default() }, &cancellation).unwrap();
    let mut cursor = rtdb_session::ResultCursor::from(
        PreparedQuery::from_prepared(prepared, &cell.memory).unwrap().execute(context, Vec::new()).await.unwrap());
    let first = cursor.encode_next_batch(|batch| {
        let batch = batch.as_record_batch();
        assert_eq!(batch.num_rows(), 1);
        rtdb_columnar::read_value(batch.schema().field(0), batch.column(0).as_ref(), 0).unwrap()
    }).await.unwrap().unwrap();
    assert_eq!(first, Value::Utf8("first".into()));
    (cell, writer, seat, cursor, unread)
}

/// What the caller of `cursor` is told when the rest of its answer cannot be read.
async fn told_after_delivery(cursor: &mut rtdb_session::ResultCursor, writer: &Attachment) -> (Kind, Anomaly) {
    use rtdb_session::restart::{after_delivery, still_reads};
    let lost = cursor.encode_next_batch(|_| ()).await.unwrap_err();
    let kind = lost.kind.clone();
    let handle = writer.placed().handle();
    (kind, after_delivery(lost, &cursor.statement_read(), |lost| async move { still_reads(handle, &lost).await }).await)
}

#[tokio::test]
async fn a_read_that_an_erase_overtakes_after_part_of_its_answer_tells_the_caller_to_start_again() {
    let (cell, writer, _seat, mut cursor, _) = half_delivered().await;
    erase_and_puncture(&cell, &writer, 2).await;
    let (lost, told) = told_after_delivery(&mut cursor, &writer).await;
    assert_eq!(lost, Kind::Fault(rtdb_value::error::FaultKind::KeyLost));
    assert_eq!(told.code.name, "rtdb.session/root-collected");
}

#[tokio::test]
async fn a_read_whose_masks_miss_an_erase_after_part_of_its_answer_is_told_to_open_again() {
    use rtdb_database::read_progress::{ERASED_SINCE_BASIS, erased_since_basis};
    let (_cell, _writer, _seat, cursor, _) = half_delivered().await;
    let outran = Anomaly::from_code(ERASED_SINCE_BASIS, "An erase outran the read");
    let told = rtdb_session::restart::after_delivery(outran, &cursor.statement_read(), |_| async { Ok(false) }).await;
    assert!(erased_since_basis(&told));
}

#[tokio::test]
async fn a_read_that_finds_a_file_of_the_newest_root_damaged_after_part_of_its_answer_tells_the_damage() {
    let (cell, writer, _seat, mut cursor, unread) = half_delivered().await;
    for unit in unread {
        // The header stays whole, so the key is found and what it opens is damaged.
        let body = cell.store().header_of(&unit).await.unwrap().physical(&(0..1)).start as usize;
        let mut bytes = cell.read_unit_leaf_bytes(&unit).await.to_vec();
        for byte in &mut bytes[body..] { *byte ^= 1; }
        cell.overwrite_unit_leaf_bytes(&unit, bytes.into()).await;
    }
    let (lost, told) = told_after_delivery(&mut cursor, &writer).await;
    assert_eq!(lost, Kind::Fault(rtdb_value::error::FaultKind::CorruptObject));
    assert_eq!(told.kind, Kind::Fault(rtdb_value::error::FaultKind::CorruptObject));
}

#[tokio::test]
async fn both_heads_give_a_scoped_read_the_same_label_filter() {
    use rtdb_tx::transact::Declaration;
    use rtdb_value::labels::LabelScope;

    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancel = CancellationToken::new();
    let declared = single(1, CatalogEffect::Declare {
        table: TableRef::new("public", "notes"), change: fixtures::fold::label_visibility("label"),
    });
    assert_eq!(writer.write().transact(declared.into(), &cancel).await.unwrap().outcome, Outcome::Then);
    let mut labelled = write(2, "row", None);
    let RowEffect::Put { rows, .. } = &mut labelled.then.rows[0] else { unreachable!() };
    rows[0].cells.insert("label".into(), Cell::Value(Value::Binary(vec![1])));
    let raw = writer.write().transact(labelled.into(), &cancel).await.unwrap();
    let scope = ServingScope {
        labels: LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::from([vec![1]]) },
        receipt_namespace: [7; 32], hold: None,
    };

    let mut columns = Vec::new();
    for reply in both_heads(&writer, ReadSelector::exact(raw.basis)).await {
        let (view, basis) = scope.query(&reply, writer.placed().files(), &cell.memory, ReadSelector::latest(), Timestamp(11)).await.unwrap();
        assert_eq!(basis, raw.basis);
        assert_eq!(view.reader_scope, rtdb_value::labels::ReaderScope::scoped(scope.labels.clone()));
        let unloaded = view.read.into_admitted().unloaded(Arc::clone(&cell.buffers)).unwrap();
        columns.push(unloaded.read().snapshot().label_column(&TableRef::new("public", "notes")).map(str::to_owned));
    }
    assert_eq!(columns[0], Some("label".to_owned()));
    assert_eq!(columns[0], columns[1]);
}

/// A writer that committed row 1 ("one"), for a successor on another node to supersede and write on while the first
/// writer's mirror stays where it was: the cell, the first writer and the basis of row 1.
async fn superseded_writer() -> (HostedCell, Attachment, Basis) {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let written = writer.write().transact(note(1, 1, "one").into(), &CancellationToken::new()).await.unwrap().basis;
    (cell, writer, written)
}

#[tokio::test]
async fn an_exact_read_at_an_old_cut_is_served_from_the_mirror_while_the_log_runs_ahead_with_row_writes() {
    let (cell, writer, written) = superseded_writer().await;
    let mut successor = cell.writer(Uuid::from_u128(1), 2).await;
    for key in 2..6 {
        successor.transact(note(key, i64::from(key), "later")).await.unwrap();
    }

    let mirrored = writer.placed().handle().mirrored_head(ReadSelector::exact(written)).await.unwrap().expect("row writes leave the mirror serving");
    assert_eq!(mirrored.cut().basis.order(successor.applied_head().await.unwrap().cut().basis), Some(std::cmp::Ordering::Less), "the log ran ahead of the mirror");
    let view = admit_from(&writer, Arc::new(mirrored.unmasked()), ReadSelector::exact(written)).await.unwrap();
    assert_eq!(view.cut().basis, written);
    assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
}

#[tokio::test]
async fn an_old_exact_cut_is_served_from_the_mirror_past_flushes_and_a_history_window_narrowing_in_the_tail() {
    let (cell, writer, written) = superseded_writer().await;
    let mut successor = cell.writer(Uuid::from_u128(1), 2).await;
    successor.set_history_window(Duration::from_micros(1)).await.unwrap();
    for key in 2..6 {
        successor.transact(note(key, i64::from(key), "later")).await.unwrap();
        successor.flush().await.unwrap();
    }

    let at = ReadSelector::exact(written);
    let reply = writer.placed().handle().mirrored_head(at).await.unwrap().expect("floor raises past the mirror leave it serving");
    assert_eq!(reply.cut().basis.order(successor.applied_head().await.unwrap().cut().basis), Some(std::cmp::Ordering::Less), "the log ran ahead of the mirror");
    let view = admit_from(&writer, Arc::new(reply.unmasked()), at).await.unwrap();
    assert_eq!(view.cut().basis, written);
    assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
}

#[tokio::test]
async fn an_exact_cut_the_mirror_still_covers_is_served_from_it_however_far_the_clock_has_run_past_the_window() {
    let (cell, clock, writer, seat) = clocked_writer().await;
    let cancellation = CancellationToken::new();
    let first = writer.write().transact(write(1, "one", None).into(), &cancellation).await.unwrap();
    seat.maintenance().set_history_window(Duration::from_micros(100)).await.unwrap();
    clock.advance_to(first.system_time.0 + 1_000_000);
    writer.write().transact(write(2, "two", None).into(), &cancellation).await.unwrap();

    let at = ReadSelector::exact(first.basis);
    let reply = writer.placed().handle().mirrored_head(at).await.unwrap().expect("a quiet writer's mirror serves");
    let view = admit_from(&writer, Arc::new(reply.unmasked()), at).await.unwrap();
    assert_eq!(view.cut().basis, first.basis);
    assert_eq!(titles(view, &cell).await, vec![Value::Utf8("one".into())]);
}

#[tokio::test]
async fn an_exact_read_at_an_old_cut_takes_the_confirmed_path_past_an_erase_and_reads_the_row_erased() {
    let (cell, writer, written) = superseded_writer().await;
    let mut successor = cell.writer(Uuid::from_u128(1), 2).await;
    cell.pass_writes();
    successor.transact(erase_note(2, 1)).await.unwrap();
    successor.transact(note(3, 3, "later")).await.unwrap();

    assert!(writer.placed().handle().mirrored_head(ReadSelector::exact(written)).await.unwrap().is_none());
    let view = writer.query().admit(ReadSelector::exact(written), Timestamp(10), &CancellationToken::new()).await.unwrap();
    assert_eq!(view.cut().basis, written);
    assert_eq!(titles(view, &cell).await, Vec::<Value>::new());
}

fn linearizable() -> ReadSelector { ReadSelector::linearizable() }

/// Node 1 writes `id`, then node 2 takes it over and writes too: the deposed writer and its successor.
async fn deposed_writer(cell: &HostedCell, id: Uuid) -> (Attachment, Attachment, Basis) {
    let serving = |database| Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(database)), Arc::clone(&cell.memory)));
    cell.create(id).await;
    let cancellation = CancellationToken::new();
    let db_writer = serving(cell.writer(id, 1).await);
    let first = db_writer.write().transact(note(1, 1, "one").into(), &cancellation).await.unwrap().basis;
    let view = db_writer.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
    assert_eq!(view.cut().basis, first, "a linearizable read is served while the writer holds");
    let successor = serving(cell.writer(id, 2).await);
    let second = successor.write().transact(note(2, 2, "two").into(), &cancellation).await.unwrap().basis;
    (db_writer, successor, second)
}

#[tokio::test]
async fn a_resend_to_the_writer_with_the_same_fingerprint_returns_the_decided_outcome() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = Uuid::from_u128(9);
    cell.create(id).await;
    let writer = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    let fingerprinted = |title: &str, fingerprint: [u8; 32]| GuardedWrite { request_digest: Some(fingerprint), ..note(3, 1, title) };
    let decided = writer.write().transact(fingerprinted("first", [5; 32]).into(), &cancellation).await.unwrap();
    assert_eq!(decided.outcome, Outcome::Then);
    let answered = writer.write().transact(fingerprinted("resolved again", [5; 32]).into(), &cancellation).await.unwrap();
    assert_eq!((answered.basis, &answered.outcome, answered.replayed), (decided.basis, &Outcome::Then, true),
        "a resend resolved afresh under the same key and fingerprint is answered the decided outcome");
    let refused = writer.write().transact(fingerprinted("another", [6; 32]).into(), &cancellation).await.unwrap_err();
    assert_eq!(refused.code.name, "rtdb/idempotency-key", "another fingerprint under the key is refused");
}

#[tokio::test]
async fn a_deposed_writer_refuses_a_linearizable_read_instead_of_serving_it_stale() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let cancellation = CancellationToken::new();
    let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
    let refusal = db_writer.query().admit(linearizable(), Timestamp(1000), &cancellation).await.err().unwrap();
    assert_eq!(refusal.code.name, rtdb_value::error::NOT_HELD, "the deposed writer does not answer from its stale state");
    let view = successor.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
    assert_eq!(view.cut().basis, second, "the new writer serves its own commit");
}

#[tokio::test]
async fn a_deposed_writer_cannot_commit_once_another_member_takes_over() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(10)));
    let cancellation = CancellationToken::new();
    let (db_writer, successor, second) = deposed_writer(&cell, Uuid::from_u128(7)).await;
    let refused = db_writer.write().transact(note(99, 99, "deposed").into(), &cancellation).await;
    assert!(refused.is_err(), "a deposed writer's write does not commit: {refused:?}");
    let view = successor.query().admit(linearizable(), Timestamp(1000), &cancellation).await.unwrap();
    assert_eq!(view.cut().basis, second, "the deposed writer's writes are visible nowhere");
}

#[tokio::test]
async fn adapter_empty_read_keeps_a_bounded_delivery_view() {
    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await)), Arc::clone(&cell.memory));
    let (read, view) = driver.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
    assert_eq!(read.cut.basis.database_id(), *id.as_bytes());
    assert!(read.answers.is_empty(), "a read that names no query reads the cut alone");
    let grant = view.grant(&CancellationToken::new()).await.unwrap();
    assert!(grant.is_bounded());
    grant.transport().check().unwrap();
}

fn notes() -> rtdb_typed::model::TableName {
    rtdb_typed::model::TableName::new("app", "notes").unwrap()
}

fn notes_definition() -> rtdb_typed::submit::Mutation {
    use rtdb_typed::model::{ColumnDef, ColumnType, TableDef};
    rtdb_typed::submit::Mutation::Define(TableDef {
        table: notes(),
        columns: vec![ColumnDef { name: "text".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }],
        indexes: Vec::new(),
        valid_mode: false.into(),
        expires: false,
        place_by: None,
        domain: None,
    })
}

/// A put of the note `id` at the place `public`, or its delete when `text` is `None`.
fn note_write(id: &[u8], text: Option<&str>) -> rtdb_typed::submit::Mutation {
    use rtdb_typed::submit::{Mutation, PutRow, Term};
    match text {
        Some(text) => Mutation::Put {
            table: notes(),
            row: PutRow {
                bound_debits: Default::default(),
                id: id.to_vec(),
                place: b"public".to_vec(),
                units: BTreeSet::new(),
                valid_from: None,
                valid_to: None,
                expires: None,
                columns: [("text".to_owned(), Term::Value(rtdb_typed::model::Value::Utf8(text.into())))].into(),
            },
        },
        None => Mutation::Delete { table: notes(), place: b"public".to_vec(), id: id.to_vec(), units: Default::default() },
    }
}

fn typed_submit(database_id: [u8; 16], retry: u8, ops: Vec<rtdb_typed::submit::Mutation>) -> rtdb_typed::submit::Submit {
    rtdb_typed::submit::Submit {
        fence_lineage: None, blinding: None,
        database_id: rtdb_value::coord::LogId::of(rtdb_value::coord::DatabaseId(database_id)).bytes(),
        retry_key: rtdb_value::retry_identity::RetryIdentity::perpetual(vec![retry; 16]).unwrap(),
        guards: vec![],
        ops,
        alternative: None,
        within: None,
    }
}

/// Submits `ops` to `writer` as the typed retry `retry` at `epoch`, answering the receipt.
macro_rules! submit_typed {
    ($writer:expr, $epoch:expr, $retry:expr, $ops:expr) => {{
        let writer = $writer;
        let submit = typed_submit(writer.database_id(), $retry, $ops);
        writer.adapter_submit($epoch, [4; 32], submit, None, DecisionVisibility::unrestricted()).await.unwrap().0
    }};
}

/// One query over `app.notes` at the place `public`.
fn notes_query(shape: rtdb_typed::query::Shape) -> rtdb_typed::query::Query {
    use rtdb_typed::filter::{Predicate, ValidSelect};
    rtdb_typed::query::Query {
        predicate: Predicate {
            table: notes(),
            places: BTreeSet::from([b"public".to_vec()]),
            families: BTreeSet::new(),
            valid: ValidSelect::All,
            filter: None,
        },
        shape,
        staged: Default::default(),
        section_after: None,
    }
}

fn notes_fusion(
    text_index: &str, vector_index: &str, vector: Vec<rtdb_typed::model::F32>,
    near: Option<rtdb_typed::query::Nearness>,
) -> rtdb_typed::query::Shape {
    use rtdb_typed::{model::F64, query::{FuseComponent, FuseRank, Projection, Shape}};
    let predicate = notes_rows(1, false, None).predicate;
    let component = |rank| FuseComponent {
        project: Projection::All,
        predicate: predicate.clone(), rank, weight: F64(1.0), staged: Default::default(),
    };
    Shape::Fuse {
        components: vec![
            component(FuseRank::Text { index: text_index.into(), query: "fox".into() }),
            component(FuseRank::Vector { index: vector_index.into(), vector, near, within: None }),
        ],
        limit: 1, after: None,
    }
}

fn notes_rows(limit: u32, descending: bool, after: Option<rtdb_typed::filter::Keyset>) -> rtdb_typed::query::Query {
    use rtdb_typed::filter::{Column, OrderKey};
    notes_query(rtdb_typed::query::Shape::Rows {
        project: rtdb_typed::query::Projection::All,
        order: vec![OrderKey { column: Column::Id, descending }],
        limit,
        after,
    })
}

/// The rows of the read's one answer, with their origins.
fn answered_rows(read: &rtdb_database::feeds::AdapterRows) -> (Vec<rtdb_typed::read::AdapterRow>, Option<rtdb_typed::filter::Keyset>) {
    match &read.answers[..] {
        [rtdb_typed::read::TypedAnswer { answer: rtdb_typed::query::Answer::Rows { rows, resume }, .. }] => (rows.clone(), resume.clone()),
        other => panic!("expected one rows answer: {other:?}"),
    }
}

fn note_text(row: &rtdb_typed::model::Row) -> Option<&str> {
    match row.columns.get("text") {
        Some(rtdb_typed::model::Value::Utf8(text)) => Some(text),
        _ => None,
    }
}

/// A typed-table writer that defines `app.notes`, then flushes after each of its writes but the last, so that
/// each earlier write lands in a file of its own and the last stays live. The clock passes the cell's flush age
/// before each flush, so every flush cuts, and nothing compacts: the cell runs no compaction job.
async fn notes_table(
    definition: rtdb_typed::submit::Mutation,
    writes: &[(&[u8], Option<&str>)],
) -> (HostedCell, HostedDatabase) {
    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 0, vec![definition]);
    for (index, (key, text)) in writes.iter().enumerate() {
        clock.advance_by(10);
        submit_typed!(&writer, epoch, index as u8 + 1, vec![note_write(key, *text)]);
        if index + 1 < writes.len() {
            clock.advance_by(61_000_000);
            assert!(writer.flush().await.unwrap().is_some(), "a write past the flush age is flushed");
        }
    }
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    (cell, driver)
}

#[tokio::test]
async fn a_typed_read_is_served_from_a_placed_database_without_a_sql_session() {
    let (_cell, database) = notes_table(notes_definition(), &[(b"key", Some("value"))]).await;
    let (page, _) = database.adapter_read(
        vec![notes_rows(1, false, None)], None, rtdb_database::feeds::AdapterReadEvidence::None,
        &rtdb_value::labels::ReaderScope::Unrestricted, &CancellationToken::new(),
        false,
    ).await.unwrap();
    let (rows, _) = answered_rows(&page);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].0.id.as_slice(), b"key");
    assert_eq!(note_text(&rows[0].0), Some("value"));
}

#[tokio::test]
async fn primary_rows_report_one_page_of_work_on_a_large_live_table() {
    use rtdb_typed::{filter::Keyset, model::Value, query::{Projection, Shape}, read::AccessPath};
    use rtdb_value::place::row_key;

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 0, vec![notes_definition()]);
    for batch in 0..4u16 {
        let start = batch * 1024;
        let rows = (start..start + 1024).map(|key| note_write(&key.to_be_bytes(), Some("value"))).collect();
        submit_typed!(&writer, epoch, (batch + 1) as u8, rows);
    }
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = rtdb_value::labels::ReaderScope::Unrestricted;
    let mut after = None;
    for first in [0u16, 4] {
        let query = notes_query(Shape::PrimaryRows { project: Projection::All, limit: 4, after, include_system_from: false });
        let (page, _) = driver.adapter_read(
            vec![query], None, rtdb_database::feeds::AdapterReadEvidence::None, &scope, &cancel, true,
        ).await.unwrap();
        let (rows, resume) = answered_rows(&page);
        let ids = rows.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>();
        assert_eq!(ids, (first..first + 4).map(|id| id.to_be_bytes().to_vec()).collect::<Vec<_>>());
        assert_eq!(resume.as_ref().unwrap().0, vec![Value::Binary(row_key(b"public", &(first + 3).to_be_bytes()))]);
        let [work] = page.work.as_slice() else { panic!("expected one query work report") };
        assert_eq!(work.access, AccessPath::PrimaryKeySeek);
        assert_eq!((work.rows_examined, work.rows_returned), (5, 4));
        after = resume;
    }
    let (page, _) = driver.adapter_read(
        vec![notes_rows(4, false, None)], None, rtdb_database::feeds::AdapterReadEvidence::None, &scope, &cancel, true,
    ).await.unwrap();
    let (rows, resume) = answered_rows(&page);
    let ids = (0..4u16).map(|id| id.to_be_bytes().to_vec()).collect::<Vec<_>>();
    assert_eq!(rows.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>(), ids);
    let last = Value::Binary(row_key(b"public", &3u16.to_be_bytes()));
    assert_eq!(resume, Some(Keyset(vec![last])));
    assert!(page.recorded_answers[0].is_some());
    let [work] = page.work.as_slice() else { panic!("expected one query work report") };
    assert_eq!(work.access, AccessPath::PrimaryKeySeek);
    assert_eq!((work.rows_examined, work.rows_returned), (5, 4));
}

#[tokio::test]
async fn typed_read_work_excludes_superseded_and_deleted_versions_across_files() {
    let mut writes = Vec::<(&[u8], Option<&str>)>::new();
    for (index, key) in [b"a" as &[u8], b"ab", b"b", b"ba", b"bb", b"c", b"ca", b"d"].into_iter().enumerate() {
        writes.push((key, Some(if index % 2 == 0 { "even" } else { "odd" })));
    }
    writes.push((b"ba", None));
    writes.push((b"c", Some("again")));
    writes.push((b"ab", None));
    writes.push((b"e", Some("live")));
    let (_cell, driver) = notes_table(notes_definition(), &writes).await;
    let cancel = CancellationToken::new();
    let (whole, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, true).await.unwrap();
    let (rows, resume) = answered_rows(&whole);
    assert_eq!(resume, None);
    let live = rows.iter().map(|(row, _)| (row.id.clone(), note_text(row).map(str::to_owned))).collect::<Vec<_>>();
    let expected: Vec<(Vec<u8>, Option<String>)> = [
        (&b"a"[..], "even"), (b"b", "even"), (b"bb", "even"), (b"c", "again"), (b"ca", "even"), (b"d", "odd"), (b"e", "live"),
    ].into_iter().map(|(id, text)| (id.to_vec(), Some(text.to_owned()))).collect();
    assert_eq!(live, expected, "eight keys and a live one, two of them deleted and one put again");
    let [work] = whole.work.as_slice() else { panic!("expected one report") };
    assert_eq!(work.access, rtdb_typed::read::AccessPath::PrimaryKeySeek);
    assert_eq!((work.rows_examined, work.rows_returned), (7, 7));

    let (count, _) = driver.adapter_read(
        vec![notes_query(rtdb_typed::query::Shape::Count)], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel,
        true,
    ).await.unwrap();
    assert!(matches!(count.answers[0].answer, rtdb_typed::query::Answer::Count(7)));
}

#[tokio::test]
async fn typed_text_scores_over_the_place_before_filtering_and_retracts_deleted_documents() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, Compare, Filter}, model::{IndexDef, IndexKind, Value}, query::{Answer, Projection, Shape}};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text {
            column: "text".into(), analyzer: "english_stop".to_owned().try_into().unwrap(), filter_fields: vec!["text".into()],
        },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.advance_by(10);
    let before = submit_typed!(&writer, epoch, 1, vec![
        note_write(b"kept", Some("The foxes")),
        note_write(b"other", Some("owl owl owl")),
        note_write(b"another", Some("lynx lynx")),
    ]);
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    // Retract enough documents to publish the new corpus size.
    let deleted = submit_typed!(&writer, epoch, 2, vec![note_write(b"other", None), note_write(b"another", None)]);
    assert!(matches!(deleted.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })));
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Text {
        index: "by_text".into(), query: "FOX".into(), project: Projection::All, limit: 1, after: None,
    });
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("The foxes".into()),
    });

    for (at, expected) in [
        (Some(before.basis.position()), (1.0_f64 + 2.5 / 1.5).ln() * 2.2 / (1.0 + 1.2 * (0.25 + 0.75 / 2.0))),
        (None, (1.0_f64 + 0.5 / 1.5).ln()),
    ] {
        let (read, _) = driver.adapter_read(vec![query.clone()], at, NoEvidence, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        let Answer::Ranked(page) = &read.answers[0].answer else { panic!("expected text hits") };
        assert!(page.resume.is_none());
        let hits = &page.rows;
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].0.0.id.as_slice(), b"kept");
        assert!((hits[0].1.0 - expected).abs() < 1e-12, "cut {at:?}: score {}, expected {expected}", hits[0].1.0);
    }
}

#[tokio::test]
async fn typed_text_matches_boolean_phrases_and_expanded_postings() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, model::{IndexDef, IndexKind, Row, ValidTime, Value}, query::{Answer, Projection, Shape, Staged}};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.fetch_add(10, Ordering::SeqCst);
    submit_typed!(&writer, epoch, 1, vec![
        note_write(b"phrase", Some("red boat")),
        note_write(b"reversed", Some("boat red")),
        note_write(b"fuzzy", Some("boar")),
        note_write(b"wildcard", Some("foxes paid")),
        note_write(b"excluded", Some("boar paid")),
        note_write(b"blank", Some("")),
    ]);

    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = rtdb_value::labels::ReaderScope::Unrestricted;
    let probe = |query: &str| notes_query(Shape::Text {
        index: "by_text".into(), query: query.into(), project: Projection::All, limit: 0, after: None,
    });
    let mut pattern = probe(r#"fox* OR ("red boat" OR boat~1) AND NOT paid"#);
    pattern.staged = Staged::new(vec![Row {
        id: b"staged".to_vec(), place: b"public".to_vec(), units: BTreeSet::new(),
        valid: ValidTime::ALWAYS, expires: None,
        columns: [("text".into(), Value::Utf8("foxtrot".into()))].into(),
    }], vec![]).unwrap();
    let (read, _) = driver.adapter_read(
        vec![pattern, probe(r#""red boat" AND NOT paid"#), probe("NOT paid")],
        None, NoEvidence, &scope, &cancel,
        false,
    ).await.unwrap();
    for (answer, expected) in read.answers.iter().zip([
        &["fuzzy", "phrase", "reversed", "staged", "wildcard"][..],
        &["phrase"][..],
        &["blank", "fuzzy", "phrase", "reversed"][..],
    ]) {
        let Answer::Ranked(page) = &answer.answer else { panic!("expected text hits") };
        let mut ids: Vec<_> = page.rows.iter().map(|((row, _), _)| row.id.as_slice()).collect();
        ids.sort_unstable();
        assert_eq!(ids, expected.iter().map(|id| id.as_bytes()).collect::<Vec<_>>());
    }
    let Answer::Ranked(negated) = &read.answers[2].answer else { unreachable!() };
    assert!(negated.rows.iter().all(|(_, score)| score.0 == 0.0));

    let refused = driver.adapter_read(vec![probe("fox AND")], None, NoEvidence, &scope, &cancel, false).await;
    let Err(error) = refused else { panic!("expected an invalid query refusal") };
    assert_eq!(error.code, rtdb_text::errors::INVALID_SEARCH_QUERY);
}

#[tokio::test]
async fn typed_text_scores_follow_the_published_epoch_across_flush() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::{IndexDef, IndexKind}, query::{Answer, Projection, Shape}, submit::Mutation};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.fetch_add(10, Ordering::SeqCst);
    let initial = submit_typed!(&writer, epoch, 1, vec![note_write(b"a", Some("fox")), note_write(b"b", Some("owl"))]);
    clock.fetch_add(10, Ordering::SeqCst);
    let within = submit_typed!(&writer, epoch, 2, vec![note_write(b"c", Some("lynx"))]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    let outside = submit_typed!(&writer, epoch, 3, vec![note_write(b"d", Some("hare"))]);

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let probe = notes_query(Shape::Text {
        index: "by_text".into(), query: "fox".into(), project: Projection::All, limit: 1, after: None,
    });
    let mut scores = Vec::new();
    for cut in [initial.basis, within.basis, outside.basis] {
        let (read, _) = driver.adapter_read(
            vec![probe.clone()], Some(cut.position()), NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(),
            false,
        ).await.unwrap();
        let Answer::Ranked(page) = &read.answers[0].answer else { panic!("expected ranked notes") };
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].0.0.id.as_slice(), b"a");
        assert!(page.footprint.text_scores_may_be_sampled, "the same answer at each cut, whatever the corpus holds");
        scores.push(page.rows[0].1);
    }
    assert_eq!(scores[0], scores[1]);
    assert!(scores[2] > scores[1]);
}

#[tokio::test]
async fn restricted_text_scores_use_only_visible_documents() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value}, query::{Answer, Projection, Shape}, submit::{Mutation, Term}};
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let declared = writer.transact(single(81, CatalogEffect::Declare {
        table: notes().table_ref(), change: fixtures::fold::label_visibility("label"),
    })).await.unwrap();
    assert_eq!(declared.outcome, Outcome::Then);
    let put = |id: &[u8], text, label| {
        let mut mutation = note_write(id, Some(text));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.columns.insert("label".into(), Term::Value(Value::Binary(vec![label])));
        mutation
    };
    clock.advance_by(10);
    let initial = submit_typed!(&writer, epoch, 1, vec![put(b"a", "fox", 1), put(b"b", "owl", 3)]);
    clock.advance_by(10);
    let invisible = submit_typed!(&writer, epoch, 2, vec![put(b"hidden", "fox fox fox fox", 2)]);
    clock.advance_by(10);
    let within = submit_typed!(&writer, epoch, 3, vec![put(b"c", "lynx", 3)]);
    clock.advance_by(10);
    let outside = submit_typed!(&writer, epoch, 4, vec![put(b"d", "hare", 3)]);

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let probe = notes_query(Shape::Text {
        index: "by_text".into(), query: "fox".into(), project: Projection::All, limit: 1, after: None,
    });
    let scope = |labels| ReaderScope::scoped(LabelScope { read: labels, write: BTreeSet::new() });
    let allowed = scope(BTreeSet::from([vec![1], vec![3]]));
    let additional_labels = scope((1..=66u8).filter(|label| *label != 2).map(|label| vec![label]).collect());
    let mut scores = Vec::new();
    for (cut, reader) in [
        (initial.basis, &allowed), (invisible.basis, &allowed), (within.basis, &allowed),
        (outside.basis, &allowed), (within.basis, &additional_labels),
    ] {
        let (read, _) = driver.adapter_read(
            vec![probe.clone()], Some(cut.position()), NoEvidence, reader, &CancellationToken::new(),
            false,
        ).await.unwrap();
        let Answer::Ranked(page) = &read.answers[0].answer else { panic!("expected ranked notes") };
        assert_eq!(page.rows.len(), 1);
        assert_eq!(page.rows[0].0.0.id, b"a");
        assert!(!page.footprint.text_statistics_partition_limit);
        assert!(!page.footprint.text_scores_may_be_sampled, "a row label makes the reader's own corpus exact");
        scores.push(page.rows[0].1);
    }
    assert_eq!(scores[0], scores[1]);
    assert!(scores[2] > scores[1]);
    assert!(scores[3] > scores[2]);
    assert_eq!(scores[4], scores[2]);
}

#[tokio::test]
async fn typed_text_pages_resume_at_their_cut_after_the_last_tied_hit() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, model::{IndexDef, IndexKind}, query::{Answer, Projection, Shape}};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
    });
    let mut before = submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    for batch in 0..5_u8 {
        clock.fetch_add(10, Ordering::SeqCst);
        let keys = batch * 26..(batch + 1) * 26;
        before = submit_typed!(&writer, epoch, batch + 1, keys.map(|key| note_write(&[key], Some("fox"))).collect());
    }
    clock.fetch_add(10, Ordering::SeqCst);
    submit_typed!(&writer, epoch, 6, vec![note_write(&[128], None)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Text {
        index: "by_text".into(), query: "fox".into(), project: Projection::All, limit: 0, after: None,
    });
    let scope = rtdb_value::labels::ReaderScope::Unrestricted;
    let (default, _) = driver.adapter_read(vec![query.clone()], Some(before.basis.position()), NoEvidence, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(default) = &default.answers[0].answer else { panic!("expected text hits") };
    assert_eq!(default.rows.len(), 128);
    assert!(default.resume.is_some());

    let Shape::Text { limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 1000;
    let (page, _) = driver.adapter_read(vec![query.clone()], Some(before.basis.position()), NoEvidence, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(page) = &page.answers[0].answer else { panic!("expected text hits") };
    let resume = page.resume.as_ref().expect("expected a ranked continuation");
    assert_eq!(page.rows.iter().map(|((row, _), _)| row.id[0]).collect::<Vec<_>>(), (0..128).collect::<Vec<u8>>());
    assert_eq!(resume.cut.position(), before.basis.position());
    assert_eq!(resume.position.id, vec![127]);

    let mut changed = query.clone();
    let replacement = |body: &str| rtdb_typed::model::Row {
        id: vec![129], place: b"public".to_vec(), units: BTreeSet::new(),
        valid: rtdb_typed::model::ValidTime::ALWAYS, expires: None,
        columns: [("text".into(), rtdb_typed::model::Value::Utf8(body.into()))].into(),
    };
    for (body, winner) in [("fox fox fox", 129), ("owl owl owl", 0)] {
        changed.staged = rtdb_typed::query::Staged::new(vec![replacement(body)], vec![]).unwrap();
        let (shifted, _) = driver.adapter_read(
            vec![changed.clone()], Some(before.basis.position()), NoEvidence, &scope, &cancel, false,
        ).await.unwrap();
        let Answer::Ranked(shifted) = &shifted.answers[0].answer else { panic!("expected text hits") };
        assert_eq!(shifted.rows[0].0.0.id, vec![winner]);
        assert_ne!(shifted.rows[0].1, page.rows[0].1);
        assert_eq!(shifted.rows.iter().filter(|((row, _), _)| row.id == [129]).count(), usize::from(winner == 129));
    }

    let Shape::Text { after, .. } = &mut query.shape else { unreachable!() };
    *after = Some(resume.clone());
    let (continued, _) = driver.adapter_read(vec![query.clone()], Some(resume.cut.position()), NoEvidence, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(continued) = &continued.answers[0].answer else { panic!("expected text hits") };
    assert!(continued.resume.is_none());
    assert_eq!(continued.rows.iter().map(|((row, _), _)| row.id[0]).collect::<Vec<_>>(), [128, 129]);
    assert!(driver.adapter_read(vec![query], None, NoEvidence, &scope, &cancel, false).await.is_err());
}

/// A typed table that holds `rows` vectors at each of `places`, in the first quarter circle and each at its own angle, and the
/// routers that maintenance trained, activated and calibrated for them.
async fn routed_vectors(places: &[&str], rows: u16) -> (HostedCell, HostedDatabase) {
    use rtdb_typed::{model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, Value}, submit::{Mutation, Term}};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "by_v".into(),
        kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: Some(F64(0.9)), model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let rows: Vec<_> = places.iter().flat_map(|place| (0..rows).map(move |row| (place, row))).map(|(place, row)| {
        let mut mutation = note_write(&row.to_be_bytes(), Some("routed"));
        let Mutation::Put { row: put, .. } = &mut mutation else { unreachable!() };
        put.place = place.as_bytes().to_vec();
        put.columns.insert("v".into(), Term::Value(Value::Vector(vec![F32(1.0), F32(f32::from(row) / 256.0)])));
        mutation
    }).collect();
    for (retry, batch) in (1..).zip(rows.chunks(64)) {
        submit_typed!(&writer, epoch, retry, batch.to_vec());
    }

    let dispatcher = fixtures::jobs::without_workers(cell.jobs());
    let turns = rtdb_maintenance::jobs::PlanningTurns::default();
    let cancel = CancellationToken::new();
    let mut settled = false;
    for _ in 0..16 {
        clock.fetch_add(61_000_000, Ordering::SeqCst);
        settled = !dispatcher.pass(id, &*writer, &turns, &cancel).await.unwrap();
        if settled { break; }
    }
    assert!(settled, "a router takes a bounded number of passes");
    let database = HostedDatabase::new(DatabaseHandle::open(writer), Arc::clone(&cell.memory));
    (cell, database)
}

#[tokio::test]
async fn maintenance_trains_a_router_for_each_place_of_a_table() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::F32, query::{Answer, Projection, Shape, VectorRoute}};

    let places = ["public", "second", "third"];
    let (_cell, driver) = routed_vectors(&places, 768).await;
    for place in places {
        let mut query = notes_query(Shape::Vector {
            index: "by_v".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 8, after: None, within: None,
        });
        query.predicate.places = BTreeSet::from([place.as_bytes().to_vec()]);
        let (read, _) = driver.adapter_read(
            vec![query], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false,
        ).await.unwrap();
        let Answer::Nearest { served, .. } = &read.answers[0].answer else { panic!("expected vector hits") };
        assert_eq!(served.route, VectorRoute::Router, "{place}");
    }
}

#[tokio::test]
async fn the_pages_of_a_routed_vector_read_continue_in_the_default_mode_and_repeat_no_row() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::{F32, F64}, query::{Answer, Nearness, Projection, Shape, VectorRoute}};

    const ROWS: u16 = 768;
    const PAGE: u32 = 64;
    let (_cell, driver) = routed_vectors(&["public"], ROWS).await;
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Vector {
        index: "by_v".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: PAGE, after: None, within: None,
    });
    let mut cut = None;
    let mut seen = BTreeSet::new();
    let mut farthest = 0.0;
    let mut approximate = false;
    for page_number in 0.. {
        assert!(page_number <= u32::from(ROWS) / PAGE, "the continuation ends");
        let (read, _) = driver.adapter_read(vec![query.clone()], cut, NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        cut = Some(read.cut.basis.position());
        let Answer::Nearest { page, served } = &read.answers[0].answer else { panic!("expected vector hits") };
        assert_eq!(served.route, VectorRoute::Router);
        assert_eq!(served.mode, Nearness::Approximate { recall: F64(0.9) });
        assert_eq!(served.after_approximate, approximate, "a page tells whether an earlier one was approximate");
        if page_number == 0 { assert!(!served.exact, "the first page leaves the far cells closed"); }
        approximate |= !served.exact;
        for ((row, _), distance) in &page.rows {
            assert!(seen.insert(row.id.clone()), "a row is on one page only");
            assert!(farthest <= distance.0, "the pages go on by distance");
            farthest = distance.0;
        }
        let Some(resume) = page.resume.clone() else { break };
        let Shape::Vector { after, .. } = &mut query.shape else { unreachable!() };
        *after = Some(resume);
    }
    assert!(seen.len() > PAGE as usize, "the read has more than one page");
}

#[tokio::test]
async fn typed_nearest_filters_signed_live_and_flushed_entries_at_the_requested_cut() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Mutation, Term}, filter::{Column, Compare, Filter}, model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, Value}, query::{Answer, Nearness, Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    definition.indexes.push(IndexDef {
        name: "by_v".into(),
        kind: IndexKind::Vector { column: "v".into(), filter_fields: vec!["text".into()], recall: Some(F64(0.9)), model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace },
    });
    let vector = |id, label, components: [f32; 2]| {
        let mut mutation = note_write(id, Some(label));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.columns.insert("v".into(), Term::Value(Value::Vector(components.map(F32).to_vec())));
        mutation
    };
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.fetch_add(10, Ordering::SeqCst);
    let first = submit_typed!(&writer, epoch, 1, vec![
        vector(b"a", "wanted", [1.0, 0.0]),
        vector(b"b", "wanted", [0.0, 1.0]),
        vector(b"c", "outside", [1.0, 0.0]),
    ]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    clock.fetch_add(10, Ordering::SeqCst);
    let later = submit_typed!(&writer, epoch, 2, vec![note_write(b"a", None), vector(b"d", "wanted", [1.0, 0.0])]);
    clock.fetch_add(10, Ordering::SeqCst);
    let promoted = submit_typed!(&writer, epoch, 3, vec![vector(b"b", "wanted", [1.0, 0.0])]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Vector {
        index: "by_v".into(), vector: vec![F32(1.0), F32(0.0)], near: None, project: Projection::All, limit: 1, after: None, within: None,
    });
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("wanted".into()),
    });
    for (cut, winner) in [(first.basis, b"a"), (later.basis, b"d"), (promoted.basis, b"b")] {
        let (page, _) = driver.adapter_read(vec![query.clone()], Some(cut.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        let Answer::Nearest { page, served } = &page.answers[0].answer else { panic!("expected vector hits") };
        assert!(page.footprint.derived.is_some());
        assert_eq!(page.rows[0].0.0.id.as_slice(), winner);
        assert_eq!(page.rows[0].1, F64(0.0));
        assert_eq!(served.mode, Nearness::Approximate { recall: F64(0.9) });
        assert!(served.exact);
        assert_eq!(served.examined, 2);
        if cut == promoted.basis {
            let Shape::Vector { after, .. } = &mut query.shape else { unreachable!() };
            *after = Some(page.resume.clone().expect("equal-distance runner-up"));
            let (tail, _) = driver.adapter_read(
                vec![query.clone()], Some(cut.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel, false,
            ).await.unwrap();
            let Answer::Nearest { page, served } = &tail.answers[0].answer else { panic!("expected vector tail") };
            assert!(served.exact);
            assert_eq!(page.rows[0].0.0.id, b"d".to_vec());
            assert!(page.resume.is_none());
        }
    }
}

#[tokio::test]
async fn typed_fuse_resumes_the_two_section_rankings_at_their_shared_cut() {
    use rtdb_adapter_api::typed::{ranked_cursor, ranked_cursor_to_wire};
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Mutation, Term}, model::{ColumnDef, ColumnType, F32, IndexDef, IndexKind, Value}, query::{Answer, Nearness, Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    definition.indexes.extend([
        IndexDef {
            name: "by_text".into(),
            kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() },
        },
        IndexDef {
            name: "by_v".into(),
            kind: IndexKind::Vector { column: "v".into(), filter_fields: Vec::new(), recall: None, model: None, router: rtdb_index::projection::RouterScheme::LearnedPerPlace },
        },
    ]);
    let vector = |id, place: &[u8], components: [f32; 2]| {
        let mut mutation = note_write(id, Some("fox"));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("v".into(), Term::Value(Value::Vector(components.map(F32).to_vec())));
        mutation
    };
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.fetch_add(10, Ordering::SeqCst);
    let both = submit_typed!(&writer, epoch, 1, vec![vector(b"a", b"west", [0.0, 1.0]), vector(b"b", b"east", [1.0, 0.0])]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 2, vec![Mutation::Delete { table: notes(), place: b"west".to_vec(), id: b"a".to_vec(), units: Default::default() }]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = ReaderScope::Unrestricted;
    let mut query = notes_query(notes_fusion("by_text", "by_v", vec![F32(1.0), F32(0.0)], Some(Nearness::Exact)));
    query.predicate.places = BTreeSet::from([b"east".to_vec(), b"west".to_vec()]);
    let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
    for component in components { component.predicate = query.predicate.clone(); }
    let (read, _) = driver.adapter_read(vec![query.clone()], Some(both.basis.position()), NoEvidence, &scope, &cancel, false).await.unwrap();
    assert!(read.local_sections);
    let Answer::Fused { page, served, .. } = &read.answers[0].answer else { panic!("expected fused hits") };
    assert!(page.footprint.derived.is_some());
    assert!(served[1].unwrap().exact);
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].0.row.0.id.as_slice(), b"b");
    assert_eq!(page.rows[0].0.ranks, vec![Some(2), Some(1)]);
    let Answer::Fused { truncated, .. } = &read.answers[0].answer else { unreachable!() };
    assert_eq!(truncated, &[false, false], "both rows fit within every component's depth");
    let score = page.rows[0].1;
    assert_eq!(score.0.to_be_bytes(), (1.0_f64 / 61.0 + 1.0 / 62.0).to_be_bytes());

    let Shape::Fuse { after, .. } = &mut query.shape else { unreachable!() };
    let wire = ranked_cursor_to_wire(page.resume.as_ref().unwrap());
    assert_eq!(wire.place.as_ref(), b"east");
    let cursor = ranked_cursor(&wire).unwrap();
    assert_eq!(cursor.cut, both.basis);
    *after = Some(cursor);
    let (read, _) = driver.adapter_read(vec![query], Some(both.basis.position()), NoEvidence, &scope, &cancel, false).await.unwrap();
    let Answer::Fused { page, .. } = &read.answers[0].answer else { panic!("expected fused hits") };
    assert_eq!(page.rows.len(), 1);
    assert_eq!(page.rows[0].0.row.0.id.as_slice(), b"a");
    assert_eq!(page.rows[0].0.ranks, vec![Some(1), Some(2)]);
    assert_eq!(page.rows[0].1, score);
    assert!(page.resume.is_none());
}

#[tokio::test]
async fn weighted_fuse_reads_filtered_tables_at_one_cut_across_compaction() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{
        filter::{Column, Compare, Filter},
        model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, TableName, Value},
        query::{Answer, Nearness, Shape},
        submit::{Mutation, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut left) = notes_definition() else { unreachable!() };
    left.indexes.push(IndexDef { name: "words".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: Default::default(), filter_fields: Vec::new() } });
    let right_table = TableName::new("app", "vectors").unwrap();
    let mut right = left.clone();
    right.table = right_table.clone();
    right.indexes.clear();
    right.columns.push(ColumnDef { name: "v".into(), ty: ColumnType::Vector { dims: 2 }, nullable: true, backfill: None });
    right.indexes.push(IndexDef { name: "vectors".into(), kind: IndexKind::Vector {
        column: "v".into(), filter_fields: Vec::new(), model: None, recall: None,
        router: rtdb_index::projection::RouterScheme::LearnedPerPlace,
    } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(left), Mutation::Define(right)]);
    let vector = |id, embedding| {
        let Mutation::Put { mut row, .. } = note_write(id, Some("fox")) else { unreachable!() };
        row.columns.insert("v".into(), Term::Value(embedding));
        Mutation::Put { table: right_table.clone(), row }
    };
    submit_typed!(&writer, epoch, 1, vec![note_write(b"excluded", Some("fox")), note_write(b"same", Some("fox"))]);
    clock.advance_by(61_000_000);
    writer.flush().await.unwrap().unwrap();
    let cut = submit_typed!(&writer, epoch, 2, vec![
        vector(b"same", Value::Vector(vec![F32(1.0), F32(0.0)])), vector(b"null", Value::Null),
    ]).basis.position();
    clock.advance_by(61_000_000);
    writer.flush().await.unwrap().unwrap();
    submit_typed!(&writer, epoch, 3, vec![Mutation::Delete {
        table: right_table.clone(), place: b"public".to_vec(), id: b"same".to_vec(), units: Default::default(),
    }]);

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let mut query = notes_query(notes_fusion("words", "vectors", vec![F32(1.0), F32(0.0)], Some(Nearness::Exact)));
    let Shape::Fuse { components, limit, .. } = &mut query.shape else { unreachable!() };
    *limit = 8;
    components[0].predicate.filter = Some(Filter::Compare {
        column: Column::Id, op: Compare::Eq, value: Value::Id(b"same".to_vec()),
    });
    components[1].predicate.table = right_table.clone();
    query.predicate = components[0].predicate.clone();

    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let read = |query| driver.adapter_read(vec![query], Some(cut), NoEvidence, &scope, &cancel, false);
    let (page, _) = read(query.clone()).await.unwrap();
    assert_eq!(page.cut.basis.position(), cut);
    let Answer::Fused { page, .. } = &page.answers[0].answer else { panic!("expected fusion") };
    let hits = |page: &rtdb_typed::query::RankedPage<rtdb_typed::query::FusedHit<rtdb_typed::read::AdapterRow>>| {
        page.rows.iter().map(|(hit, score)| (hit.table.clone(), hit.row.0.id.clone(), hit.ranks.clone(), score.0.to_be_bytes()))
            .collect::<Vec<_>>()
    };
    let before = hits(page);
    let reciprocal = (1.0_f64 / 61.0).to_be_bytes();
    assert_eq!(before, [
        (notes(), b"same".to_vec(), vec![Some(1), None], reciprocal),
        (right_table.clone(), b"same".to_vec(), vec![None, Some(1)], reciprocal),
    ]);

    cell.logs().compact_all(id, &writer).await.unwrap();
    let (page, _) = read(query.clone()).await.unwrap();
    let Answer::Fused { page, .. } = &page.answers[0].answer else { panic!("expected fusion") };
    assert_eq!(hits(page), before);

    let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
    components[0].weight = F64(0.0);
    let (page, _) = read(query.clone()).await.unwrap();
    let Answer::Fused { page, .. } = &page.answers[0].answer else { panic!("expected fusion") };
    assert_eq!(hits(page), before[1..]);

    let Shape::Fuse { components, .. } = &mut query.shape else { unreachable!() };
    let repeated = components[1].clone();
    components.resize(33, repeated);
    assert!(read(query).await.is_err());
}

#[tokio::test]
async fn a_lost_total_section_rederives_the_retraction_from_retained_rows() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, model::{IndexDef, IndexKind, Value}, query::{Answer, Shape}};
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Total { group_by: vec!["text".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
    });
    let projection = rtdb_typed::index_projection::section_key(&definition, "by_text", 0).unwrap().identity;
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.advance_by(10);
    let first = submit_typed!(&writer, epoch, 1, vec![note_write(b"a", Some("before"))]);
    let (through, _) = writer.retained_root(None).await.unwrap();
    assert!(through >= first.basis.position());
    let second = submit_typed!(&writer, epoch, 2, vec![note_write(b"a", Some("after"))]);
    let (through, _) = writer.retained_root(None).await.unwrap();
    assert!(through >= second.basis.position());

    let table = notes().table_ref();
    let head = writer.applied_head().await.unwrap().make_resident(std::slice::from_ref(&table)).await.unwrap();
    let lost = head.snapshot().trie_entries(&table).unwrap().into_iter()
        .flat_map(|trie| {
            let sections = trie.index_sections();
            sections.sections.iter().filter(move |((identity, _), _)| *identity == projection)
                .map(move |(_, section)| (sections.last_written, &section.key))
        })
        .max_by_key(|(last_written, _)| *last_written)
        .expect("the updated row publishes the by_text total section");
    assert!(lost.0.is_some_and(|last_written| last_written >= second.basis.position()));
    cell.lose_units(&BTreeSet::from([lost.1.clone()])).await;
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let query = |value: &str| notes_query(Shape::Total { frame: None, index: "by_text".into(), group: vec![Value::Utf8(value.into())] });
    for (at, count) in [(first.basis.position(), 1), (second.basis.position(), 0)] {
        let (page, _) = driver.adapter_read(
            vec![query("before"), query("after")], Some(at), NoEvidence, &ReaderScope::Unrestricted, &cancel,
            false,
        ).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Total { count, sums: Vec::new() });
        assert_eq!(page.answers[1].answer, Answer::Total { count: 1 - count, sums: Vec::new() });
    }
}

#[tokio::test]
async fn a_pruned_total_rebuilds_surviving_slices_before_one_section_is_lost() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Instant, Mutation}, filter::ValidSelect, model::{IndexDef, IndexKind, Value}, query::{Answer, Shape}};
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (true).into();
    definition.indexes.push(IndexDef {
        name: "by_text".into(), kind: IndexKind::Total { group_by: vec!["text".into()], sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
    });
    let projection = rtdb_typed::index_projection::section_key(&definition, "by_text", 0).unwrap().identity;
    let put = |text, until| {
        let mut mutation = note_write(b"a", Some(text));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.valid_from = Some(Instant::At(0));
        row.valid_to = Some(Instant::At(until));
        mutation
    };
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.advance_by(10);
    let first = submit_typed!(&writer, epoch, 1, vec![put("original", 20)]);
    let (through, _) = writer.retained_root(None).await.unwrap();
    assert!(through >= first.basis.position());
    clock.advance_by(10);
    let middle = submit_typed!(&writer, epoch, 2, vec![put("intermediate", 10)]);
    let (through, _) = writer.retained_root(None).await.unwrap();
    assert!(through >= middle.basis.position());
    clock.advance_by(10);
    let current = submit_typed!(&writer, epoch, 3, vec![put("current", 10)]);
    // A replacement tied with the first retained time can leave earlier cuts at that time readable.
    clock.advance_by(10);
    let floor = submit_typed!(&writer, epoch, 4, vec![note_write(b"floor", Some("floor"))]);
    let (through, _) = writer.retained_root(None).await.unwrap();
    assert!(through >= floor.basis.position());
    assert!(first.system_time < middle.system_time && middle.system_time < current.system_time && current.system_time < floor.system_time);
    writer.raise_floor(floor.basis.position()).await.unwrap();

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    rewrite_erasures(&cell, id, &seat).await;
    let table = notes().table_ref();
    let head = seat.maintenance().applied_head().await.unwrap().make_resident(std::slice::from_ref(&table)).await.unwrap();
    assert_eq!(head.catalog().pruned_through(&table), Some(floor.system_time));
    let sections = head.snapshot().trie_entries(&table).unwrap().into_iter().flat_map(|trie| {
        trie.index_sections().sections.iter().filter(|((identity, _), _)| *identity == projection)
            .map(|(_, object)| object.key.clone())
    }).collect::<Vec<_>>();
    let files = driver.handle().files();
    assert!(!sections.is_empty());
    for key in &sections {
        let lease = files.engine_files().get(key).await.unwrap();
        let section = rtdb_index::section::Section::decode(lease.as_slice()).unwrap();
        assert!(section.entries().iter().all(|entry| entry.version.system_from != middle.system_time.0),
            "the discarded version contributes no signed entry");
    }
    let lost = sections.into_iter().last().unwrap();
    cell.lose_units(&BTreeSet::from([lost])).await;
    let query = |value: &str, at| {
        let mut query = notes_query(Shape::Total { frame: None, index: "by_text".into(), group: vec![Value::Utf8(value.into())] });
        query.predicate.valid = ValidSelect::At(at);
        query
    };
    let (page, _) = driver.adapter_read(
        vec![query("original", 5), query("original", 15), query("current", 5)],
        Some(floor.basis.position()), NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(),
        false,
    ).await.unwrap();
    assert_eq!(page.answers.len(), 3);
    for (answer, count) in page.answers.iter().zip([0, 1, 1]) {
        assert_eq!(answer.answer, Answer::Total { count, sums: Vec::new() });
    }
}

#[tokio::test]
async fn a_typed_rows_page_resumes_after_its_last_row_in_either_direction() {
    let keys: [&[u8]; 5] = [b"a", b"b", b"c", b"d", b"e"];
    let (_cell, driver) = notes_table(notes_definition(), &keys.map(|key| (key, Some("v")))).await;
    let cancel = CancellationToken::new();
    for descending in [false, true] {
        let mut after = None;
        let mut seen = Vec::new();
        loop {
            let (read, _) = driver.adapter_read(vec![notes_rows(2, descending, after.clone())], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
            let (rows, resume) = answered_rows(&read);
            assert!(rows.len() <= 2);
            seen.extend(rows.iter().map(|(row, _)| row.id.clone()));
            match resume {
                Some(resume) => {
                    assert_eq!(resume.0.last(), seen.last().map(|id| rtdb_typed::model::Value::Binary(rtdb_value::place::row_key(b"public", id))).as_ref(),
                        "a page resumes after its last row");
                    after = Some(resume);
                }
                None => break,
            }
        }
        let mut expected = keys.map(<[u8]>::to_vec).to_vec();
        if descending { expected.reverse(); }
        assert_eq!(seen, expected, "the pages partition the table in order, descending: {descending}");
    }
}

#[tokio::test]
async fn ordered_section_pages_seek_past_tied_keys_in_each_direction() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, Compare, Filter, OrderKey}, model::{IndexDef, IndexKind, Value}, query::{Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    def.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    let (_cell, driver) = notes_table(definition, &[
        (b"b", Some("x")), (b"a", Some("x")), (b"c", Some("z")), (b"skip", Some("a")), (b"d", Some("z")),
    ]).await;
    let cancel = CancellationToken::new();
    for (descending, expected) in [(false, [b"a", b"b", b"c", b"d"]), (true, [b"d", b"c", b"b", b"a"])] {
        let order = [Column::Field("text".into()), Column::Id].into_iter().map(|column| OrderKey { column, descending }).collect();
        let mut query = notes_query(Shape::Rows { project: Projection::All, order, limit: 1, after: None });
        query.predicate.filter = Some(Filter::Compare {
            column: Column::Field("text".into()), op: Compare::Ge, value: Value::Utf8("x".into()),
        });
        let mut seen = Vec::new();
        for _ in 0..expected.len() {
            let (page, _) = driver.adapter_read(vec![query.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
            let (rows, resume) = answered_rows(&page);
            assert_eq!(rows.len(), 1);
            seen.push(rows[0].0.id.clone());
            let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
            *after = resume;
        }
        assert_eq!(seen, expected.map(|id| id.to_vec()));
        assert!(matches!(query.shape, Shape::Rows { after: None, .. }));
    }
}

#[tokio::test]
async fn ordered_section_pages_break_equal_cross_place_ids_by_place_in_both_directions() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, OrderKey}, model::{IndexDef, IndexKind}, query::{Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    clock.fetch_add(10, Ordering::SeqCst);
    let put = |id, place: &[u8]| {
        let mut mutation = note_write(id, Some("same"));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.place = place.to_vec();
        mutation
    };
    submit_typed!(&writer, epoch, 1, vec![put(b"a", b"right")]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![put(b"a", b"left"), put(b"b", b"left")]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    for (descending, expected) in [
        (false, [(b'a', b"left".as_slice()), (b'a', b"right".as_slice()), (b'b', b"left".as_slice())]),
        (true, [(b'b', b"left".as_slice()), (b'a', b"left".as_slice()), (b'a', b"right".as_slice())]),
    ] {
        let order = [Column::Field("text".into()), Column::Id].into_iter().map(|column| OrderKey { column, descending }).collect();
        let mut query = notes_query(Shape::Rows { project: Projection::All, order, limit: 1, after: None });
        query.predicate.places = [b"left".to_vec(), b"right".to_vec()].into();
        for (expected_id, expected_place) in expected {
            let (read, _) = driver.adapter_read(vec![query.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
            let (rows, resume) = answered_rows(&read);
            assert_eq!(rows.len(), 1);
            assert_eq!(rows[0].0.id.as_slice(), &[expected_id]);
            assert_eq!(rows[0].0.place.as_slice(), expected_place);
            let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
            *after = resume;
        }
        assert!(matches!(query.shape, Shape::Rows { after: None, .. }));
    }
}

#[tokio::test]
async fn ordered_valid_slices_page_across_explicit_places_and_families() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Instant, Mutation}, filter::{Column, OrderKey, ValidSelect}, model::{IndexDef, IndexKind}, query::{Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (true).into();
    definition.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let put = |place: &[u8], text, from, to| {
        let mut mutation = note_write(b"a", Some(text));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.place = place.to_vec();
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        mutation
    };
    clock.fetch_add(10, Ordering::SeqCst);
    submit_typed!(&writer, epoch, 1, vec![put(b"left\0member", "a", 0, 30)]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![put(b"left\0member", "z", 10, 20), put(b"right", "a", 0, 30)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    for (descending, expected) in [
        (false, [("a", b"left\0member".as_slice(), 0), ("a", b"left\0member", 20), ("a", b"right", 0), ("z", b"left\0member", 10)]),
        (true, [("z", b"left\0member".as_slice(), 10), ("a", b"left\0member", 0), ("a", b"left\0member", 20), ("a", b"right", 0)]),
    ] {
        let order = [Column::Field("text".into()), Column::Id].into_iter().map(|column| OrderKey { column, descending }).collect();
        let mut query = notes_query(Shape::Rows { project: Projection::All, order, limit: 1, after: None });
        query.predicate.places = [b"right".to_vec()].into();
        query.predicate.families = [b"left".to_vec()].into();
        for (text, place, from) in expected {
            let (page, _) = driver.adapter_read(vec![query.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
            assert!(page.answers[0].section_footprint.is_some());
            let (rows, resume) = answered_rows(&page);
            assert_eq!(rows.len(), 1);
            let row = &rows[0].0;
            assert_eq!((note_text(row), row.place.as_slice(), row.valid.from), (Some(text), place, from));
            let Shape::Rows { after, .. } = &mut query.shape else { unreachable!() };
            *after = resume;
        }
        assert!(matches!(query.shape, Shape::Rows { after: None, .. }));
        query.predicate.valid = ValidSelect::At(15);
        let Shape::Rows { limit, .. } = &mut query.shape else { unreachable!() };
        *limit = 4;
        let (page, _) = driver.adapter_read(vec![query], None, NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        let (rows, resume) = answered_rows(&page);
        assert_eq!(rows.len(), 2);
        assert!(rows.iter().any(|(row, _)| row.place.as_slice() == b"left\0member" && note_text(row) == Some("z")));
        assert!(rows.iter().any(|(row, _)| row.place.as_slice() == b"right" && note_text(row) == Some("a")));
        assert!(resume.is_none());
    }
}

#[tokio::test]
async fn sparse_ordered_pages_and_group_fragments_resume_at_their_retained_cut() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, Compare, Filter, OrderKey}, model::{IndexDef, IndexKind, Value}, query::{AggregateFragment, Answer, Measure, MeasureFragment, Projection, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    for (batch, start) in (0..4097).step_by(64).enumerate() {
        let mutations = (start..(start + 64).min(4097)).map(|row| {
            let key = format!("{row:04}");
            note_write(key.as_bytes(), Some(&key))
        }).collect();
        clock.fetch_add(10, Ordering::SeqCst);
        submit_typed!(&writer, epoch, (batch + 1) as u8, mutations);
    }
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let order = vec![OrderKey { column: Column::Field("text".into()), descending: false }];
    let mut rows = notes_query(Shape::Rows { project: Projection::All, order, limit: 1, after: None });
    rows.predicate.filter = Some(Filter::Compare {
        column: Column::Id, op: Compare::Eq, value: Value::Id(b"4096".to_vec()),
    });
    let mut groups = notes_query(Shape::Aggregate { group_by: vec!["text".into()], measures: vec![Measure::Count] });
    let (page, _) = driver.adapter_read(
        vec![rows.clone(), groups.clone()], None, NoEvidence, &ReaderScope::Unrestricted, &cancel,
        false,
    ).await.unwrap();
    let Answer::SectionRows { rows: first, resume } = &page.answers[0].answer else { panic!("expected sparse page") };
    assert!(first.is_empty());
    assert_eq!(resume.cut, page.cut.basis);
    let tokens = driver.read_tokens();
    let mut sealed = tokens.seal_section_cursor(resume).await.unwrap();
    assert_eq!(&tokens.open_section_cursor(resume.cut, &sealed).await.unwrap(), resume);
    rows.section_after = Some(tokens.open_section_cursor(resume.cut, &sealed).await.unwrap());
    sealed[0] ^= 1;
    assert!(tokens.open_section_cursor(resume.cut, &sealed).await.is_err());
    let Answer::SectionAggregate { fragment: AggregateFragment::Groups(first), resume: Some(resume) } = &page.answers[1].answer
        else { panic!("expected first group fragment") };
    assert_eq!(first.len(), 4096);
    assert_eq!(resume.cut, page.cut.basis);
    groups.section_after = Some(resume.clone());
    let (next, _) = driver.adapter_read(
        vec![rows.clone(), groups], Some(page.cut.basis.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel,
        false,
    ).await.unwrap();
    let Answer::Rows { rows: last, resume: None } = &next.answers[0].answer else { panic!("expected final listing page") };
    assert_eq!(last[0].0.id.as_slice(), b"4096");
    let Answer::SectionAggregate { fragment: AggregateFragment::Groups(last), resume: None } = &next.answers[1].answer
        else { panic!("expected last group fragment") };
    assert_eq!(last.len(), 1);
    assert_eq!(last[0].key, [Value::Utf8("4096".into())]);
    assert_eq!(last[0].measures, [MeasureFragment::Value(Value::Int64(1))]);

    rows.predicate.filter = None;
    assert!(driver.adapter_read(
        vec![rows], Some(page.cut.basis.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel,
        false,
    ).await.is_err());
}

#[tokio::test]
async fn empty_hash_range_finds_a_removed_row_across_durable_section_runs() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value}, query::{Answer, Shape}, submit::{Mutation, Term}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "hash".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    definition.indexes.push(IndexDef { name: "by_hash".into(), kind: IndexKind::Ordered { columns: vec!["hash".into()] } });
    let after = submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]).basis.version();
    clock.fetch_add(10, Ordering::SeqCst);
    let Mutation::Put { table, mut row } = note_write(b"temporary", Some("record")) else { unreachable!() };
    row.columns.insert("hash".into(), Term::Value(Value::Binary(vec![15])));
    let occupied = submit_typed!(&writer, epoch, 1, vec![Mutation::Put { table, row }]).basis.version();
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![note_write(b"temporary", None)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let query = notes_query(Shape::EmptyRange { index: "by_hash".into(), after, lower: vec![10], upper: vec![20] });
    let (page, _) = driver.adapter_read(vec![query], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::EmptyRange { first_occupied: Some(occupied) });
    assert!(page.answers[0].read_footprint().is_none());
}

#[tokio::test]
async fn first_expiry_finds_a_passed_deadline_across_durable_index_files() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{query::{Answer, FirstExpiry, Shape}, submit::{Instant, Mutation}};
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut lasting) = notes_definition() else { unreachable!() };
    lasting.expires = true;
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(lasting)]);
    let put = |id: &[u8], expires: i64| {
        let mut mutation = note_write(id, Some("kept"));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.expires = Some(Instant::At(expires));
        mutation
    };
    clock.advance_to(110);
    let first = submit_typed!(&writer, epoch, 1, vec![put(b"renewed", 70_000_000), put(b"passed", 80_000_000)]).basis.position();
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![put(b"renewed", 90_000_000)]);
    clock.advance_to(85_000_000);
    submit_typed!(&writer, epoch, 3, vec![note_write(b"plain", Some("kept"))]);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    for (at, after, through, expected) in [
        (None, 200, None, FirstExpiry::At(80_000_000)),
        (None, 200, Some(79_999_999), FirstExpiry::Absent),
        (None, 80_000_000, None, FirstExpiry::At(90_000_000)),
        (Some(first), 200, None, FirstExpiry::At(70_000_000)),
    ] {
        let query = notes_query(Shape::FirstExpiry { after, through });
        let (page, _) = driver.adapter_read(vec![query], at, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(), false).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::FirstExpiry(expected));
        assert!(page.answers[0].read_footprint().is_some_and(|footprint| footprint.derived.is_none()));
    }
}

/// The first column of every row `sql` reads over `read`.
async fn sql_values(read: HeldRead, cell: &HostedCell, sql: &str) -> Vec<Value> {
    let time = read.cut().recorded_time.unwrap();
    let snapshot = DatabaseSnapshot::admitted(read.into_admitted(), Arc::clone(&cell.buffers), rtdb_query::open_source).unwrap().with_definitions().await.unwrap();
    let catalog = CatalogSnapshot::new("rtdb", std::collections::BTreeMap::from([("rtdb".into(), snapshot)])).unwrap();
    let prepared = rtdb_sql::prepare_in(sql, &catalog, &Default::default(), &cell.memory).unwrap();
    let context = QueryContext::new(catalog, Arc::clone(&cell.memory), time, "UTC", ReaderScope::Unrestricted, QueryOptions::default(), &CancellationToken::new()).unwrap();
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

/// SQL and a typed read of one cut agree on which rows are alive, from a flushed file and from the live table alike.
/// The clock passing `_expires` changes no answer at a cut written before it.
#[tokio::test]
async fn sql_and_typed_reads_of_one_cut_agree_on_expired_rows() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{query::{Answer, Shape}, submit::{Instant, Mutation}};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut lasting) = notes_definition() else { unreachable!() };
    lasting.expires = true;
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(lasting)]);
    let put = |id: &[u8], expires: i64| {
        let mut mutation = note_write(id, Some("kept"));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.expires = Some(Instant::At(expires));
        mutation
    };
    clock.advance_to(110);
    let flushed = submit_typed!(&writer, epoch, 1, vec![put(b"early", 70_000_000), put(b"late", 90_000_000)]).basis;
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    clock.advance_to(80_000_000);
    let passed = submit_typed!(&writer, epoch, 2, vec![put(b"live", 85_000_000)]).basis;
    clock.advance_to(90_000_000);
    let ended = submit_typed!(&writer, epoch, 3, vec![note_write(b"plain", Some("kept"))]).basis;

    let handle = Arc::new(DatabaseHandle::open(Arc::new(writer)));
    let typed = HostedDatabase::new(Arc::clone(&handle), Arc::clone(&cell.memory));
    let served = Attachment::new(HostedDatabase::new(handle, Arc::clone(&cell.memory)));
    let cancellation = CancellationToken::new();
    for (basis, live, early) in [(flushed, 2, 1), (passed, 2, 0), (ended, 1, 0)] {
        let (page, _) = typed.adapter_read(vec![notes_query(Shape::Count)], Some(basis.position()), NoEvidence, &ReaderScope::Unrestricted, &cancellation, false).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Count(live));
        for (sql, expected) in [
            ("SELECT text FROM app.notes", live),
            ("SELECT text FROM app.notes WHERE _id = X('6561726c79')", early),
            ("SELECT text FROM app.notes FOR SYSTEM_TIME ALL FOR VALID_TIME ALL", live),
        ] {
            let read = served.query().admit(ReadSelector::exact(basis), Timestamp(90_000_000), &cancellation).await.unwrap();
            assert_eq!(sql_values(read, &cell, sql).await.len() as u64, expected, "{sql} at {}", basis.position());
        }
        let read = served.query().admit(ReadSelector::exact(basis), Timestamp(90_000_000), &cancellation).await.unwrap();
        assert_eq!(sql_values(read, &cell, "SELECT COUNT(*) FROM app.notes").await, [Value::I64(live as i64)]);
    }
}

#[tokio::test]
async fn covered_aggregate_prefixes_summarize_only_live_valid_slices() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Instant, Mutation}, filter::{Column, Compare, Filter, ValidSelect}, model::{IndexDef, IndexKind, Value}, query::{Answer, Group, Measure, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (true).into();
    definition.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let put = |id: &[u8], text, from, to| {
        let mut mutation = note_write(id, Some(text));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        mutation
    };
    clock.fetch_add(10, Ordering::SeqCst);
    let mut null = put(b"null", "x", 0, 30);
    let Mutation::Put { row, .. } = &mut null else { unreachable!() };
    row.columns.clear();
    submit_typed!(&writer, epoch, 1, vec![put(b"a", "x", 0, 30), put(b"b", "x", 0, 30), null]);
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![put(b"a", "z", 10, 20)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let mut count = notes_query(Shape::Count);
    count.predicate.valid = ValidSelect::At(15);
    count.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Lt, value: Value::Utf8("z".into()),
    });
    let mut groups = count.clone();
    groups.predicate.valid = ValidSelect::All;
    groups.shape = Shape::Aggregate { group_by: vec!["text".into()], measures: vec![Measure::Count] };
    let (page, _) = driver.adapter_read(
        vec![count, groups], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(),
        true,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Count(1));
    assert_eq!(page.answers[1].answer, Answer::Groups(vec![Group {
        key: vec![Value::Utf8("x".into())], measures: vec![Value::Int64(3)],
    }]));
    assert_eq!(page.work.iter().map(|work| work.rows_examined).collect::<Vec<_>>(), [1, 3]);
    assert!(page.work.iter().all(|work| work.index.as_deref() == Some("by_text")));
}

#[tokio::test]
async fn scoped_aggregates_admit_signed_temporal_slices_and_expiry_from_sections() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::{Instant, Mutation, Term}, filter::ValidSelect, model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value}, query::{Answer, Group, Measure, Shape}};
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (true).into();
    definition.expires = true;
    definition.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    definition.indexes.push(IndexDef {
        name: "by_label_text".into(), kind: IndexKind::Ordered { columns: vec!["label".into(), "text".into()] },
    });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let declared = writer.transact(single(81, CatalogEffect::Declare {
        table: notes().table_ref(), change: fixtures::fold::label_visibility("label"),
    })).await.unwrap();
    assert_eq!(declared.outcome, Outcome::Then);
    let put = |id: &[u8], label, from, to, expires: Option<i64>| {
        let mut mutation = note_write(id, Some("x"));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.columns.insert("label".into(), Term::Value(Value::Binary(vec![label])));
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        row.expires = expires.map(Instant::At);
        mutation
    };
    clock.advance_by(10);
    let before = submit_typed!(&writer, epoch, 1, vec![
        put(b"split", 1, 0, 30, None), put(b"hidden", 2, 0, 30, None), put(b"expires", 1, 0, 30, Some(70_000_000)),
    ]).basis.position();
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    let changed = submit_typed!(&writer, epoch, 2, vec![put(b"split", 2, 10, 20, None)]).basis.position();
    clock.advance_to(80_000_000);
    let expired = submit_typed!(&writer, epoch, 3, vec![put(b"hidden", 2, 0, 30, None)]).basis.position();
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::scoped(LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::new() });
    let mut count = notes_query(Shape::Count);
    count.predicate.valid = ValidSelect::At(15);
    let groups = notes_query(Shape::Aggregate { group_by: vec!["text".into()], measures: vec![Measure::Count] });
    for (cut, point_count, slice_count) in [(before, 2, 2), (changed, 1, 3), (expired, 0, 2)] {
        let (page, _) = driver.adapter_read(
            vec![count.clone(), groups.clone()], Some(cut), NoEvidence, &scope, &CancellationToken::new(),
            false,
        ).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Count(point_count));
        assert_eq!(page.answers[1].answer, Answer::Groups(vec![Group {
            key: vec![Value::Utf8("x".into())], measures: vec![Value::Int64(slice_count)],
        }]));
        assert!(page.answers.iter().all(|answer| answer.section_footprint.is_some()));
    }
}

#[tokio::test]
async fn spatial_split_survives_restore_and_takeover() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{
        filter::{Column, Compare, Filter, OrderKey},
        model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, Value},
        query::{Answer, Nearness, Projection, Shape, SpatialArea, Staged},
        read::AccessPath,
        submit::{Evidence, Instant, Mutation, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = true.into();
    def.columns.extend([
        ColumnDef { name: "position".into(), ty: ColumnType::Point, nullable: false, backfill: None },
        ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None },
    ]);
    def.indexes = vec![
        IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } },
        IndexDef { name: "geo".into(), kind: IndexKind::Spatial { column: "position".into(), partition_fields: vec![] } },
        IndexDef { name: "words".into(), kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: vec![] } },
        IndexDef { name: "vectors".into(), kind: IndexKind::Vector {
            column: "embedding".into(), filter_fields: vec![], model: None, recall: None, router: Default::default(),
        } },
    ];
    let vector = vec![F32(1.0), F32(0.0)];
    let Mutation::Put { table, mut row } = note_write(b"a", Some("fox")) else { unreachable!() };
    row.valid_from = Some(Instant::At(0));
    row.valid_to = Some(Instant::At(30));
    row.columns.insert("position".into(), Term::Value(Value::Point { lon: F64(0.0), lat: F64(0.0) }));
    row.columns.insert("embedding".into(), Term::Value(Value::Vector(vector.clone())));
    let put = Mutation::Put { table, row };
    let written = submit_typed!(&writer, epoch, 1, vec![Mutation::Define(def), put]);
    assert!(matches!(written.adapter, Some(Evidence::Applied { .. })));
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    let retract = |from, to| Mutation::Retract {
        table: notes(), place: b"public".to_vec(), id: b"a".to_vec(), units: Default::default(),
        from: Some(Instant::At(from)), to: Some(Instant::At(to)),
    };
    let split = submit_typed!(&writer, epoch, 2, vec![retract(10, 20)]);
    assert!(matches!(split.adapter, Some(Evidence::Applied { .. })));
    clock.fetch_add(100, Ordering::SeqCst);
    let removed = submit_typed!(&writer, epoch, 3, vec![retract(0, 30)]);
    assert!(matches!(removed.adapter, Some(Evidence::Applied { .. })));
    clock.fetch_add(100, Ordering::SeqCst);
    writer.restore_to(split.system_time).await.unwrap();
    drop(writer);
    cell.past_lease();
    let writer = cell.writer(id, 2).await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let mut primary = notes_query(Shape::PrimaryRows { project: Projection::All, limit: 3, after: None, include_system_from: false });
    primary.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("fox".into()),
    });
    let mut ordered = notes_query(Shape::Rows {
        project: Projection::All, order: vec![OrderKey { column: Column::Field("text".into()), descending: false }],
        limit: 3, after: None,
    });
    ordered.predicate = primary.predicate.clone();
    let (page, _) = driver.adapter_read(vec![primary], None, NoEvidence, &scope, &cancel, true).await.unwrap();
    assert_eq!(page.work[0].access, AccessPath::PrimaryKeySeek);
    let pin = Some(page.cut.basis.position());
    let (expected, resume) = answered_rows(&page);
    assert!(resume.is_none());
    assert_eq!(expected.iter().map(|(row, _)| (row.valid.from, row.valid.to)).collect::<Vec<_>>(), [(0, Some(10)), (20, Some(30))]);
    let (page, _) = driver.adapter_read(vec![ordered], pin, NoEvidence, &scope, &cancel, true).await.unwrap();
    assert_eq!(page.work[0].access, AccessPath::OrderedIndexSeek);
    assert_eq!(answered_rows(&page), (expected.clone(), None));

    let spatial = |area| Shape::Spatial { index: "geo".into(), area, project: Projection::All, limit: 1, after: None };
    for shape in [
        spatial(SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(500.0) }),
        spatial(SpatialArea::Within { west: F64(-1.0), east: F64(1.0), south: F64(-1.0), north: F64(1.0) }),
        Shape::Text { index: "words".into(), query: "fo*".into(), project: Projection::All, limit: 1, after: None },
        Shape::Vector { index: "vectors".into(), vector, near: Some(Nearness::Exact), project: Projection::All, limit: 1, after: None, within: None },
    ] {
        let mut query = notes_query(shape);
        for (index, piece) in expected.iter().enumerate() {
            let (page, _) = driver.adapter_read(vec![query.clone()], pin, NoEvidence, &scope, &cancel, false).await.unwrap();
            let ranked = match &page.answers[0].answer {
                Answer::Ranked(page) | Answer::Nearest { page, .. } => page,
                _ => panic!("expected a ranked page"),
            };
            assert_eq!(ranked.rows.len(), 1);
            assert_eq!(&ranked.rows[0].0, piece);
            assert_eq!(ranked.resume.is_some(), index == 0);
            match &mut query.shape {
                Shape::Spatial { after, .. } | Shape::Text { after, .. } | Shape::Vector { after, .. } => *after = ranked.resume.clone(),
                _ => unreachable!(),
            }
        }
        query.staged = Staged::new(vec![], vec![(b"public".to_vec(), b"a".to_vec())]).unwrap();
        let (page, _) = driver.adapter_read(vec![query], pin, NoEvidence, &scope, &cancel, false).await.unwrap();
        match &page.answers[0].answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => assert!(page.rows.is_empty() && page.resume.is_none()),
            _ => panic!("expected an empty ranked page"),
        }
    }
}

#[tokio::test]
async fn spatial_pages_seek_signed_points_and_resume_at_the_original_cut() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::filter::{Column, Compare, Filter};
    use rtdb_typed::{submit::{Mutation, Term}, model::{ColumnDef, ColumnType, F64, IndexDef, IndexKind, Value}, query::{Answer, Projection, Shape, SpatialArea}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef { name: "position".into(), ty: ColumnType::Point, nullable: true, backfill: None });
    definition.indexes.push(IndexDef { name: "geo".into(), kind: IndexKind::Spatial {
        column: "position".into(), partition_fields: vec!["text".into()],
    } });
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    let point = |id: &[u8], partition, lon| {
        let mut mutation = note_write(id, Some(partition));
        let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
        row.columns.insert("position".into(), Term::Value(Value::Point { lon: F64(lon), lat: F64(0.0) }));
        mutation
    };
    clock.fetch_add(10, Ordering::SeqCst);
    let pinned = submit_typed!(&writer, epoch, 1, vec![
        point(b"first", "geo", 1.0), point(b"second", "geo", 2.0), point(b"distant", "geo", 20.0),
        point(b"other", "other", 0.0), note_write(b"absent", Some("geo")),
    ]).basis.position();
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());
    submit_typed!(&writer, epoch, 2, vec![point(b"second", "geo", 30.0)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Spatial {
        index: "geo".into(), area: SpatialArea::Near { lon: F64(0.0), lat: F64(0.0), radius_m: F64(500_000.0) },
        project: Projection::All, limit: 1, after: None,
    });
    query.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("geo".into()),
    });
    let (page, _) = driver.adapter_read(vec![query.clone()], Some(pinned), NoEvidence, &ReaderScope::Unrestricted, &cancel, true).await.unwrap();
    let Answer::Ranked(first) = &page.answers[0].answer else { panic!("expected a spatial page") };
    assert_eq!(first.rows[0].0.0.id, b"first");
    assert!(first.footprint.derived.is_some());
    assert_ne!(first.resume.as_ref().unwrap().generation, [0; 32]);
    assert_eq!(page.work[0].access, rtdb_typed::read::AccessPath::Spatial);
    assert_eq!(page.work[0].index.as_deref(), Some("geo"));
    assert_eq!((page.work[0].rows_examined, page.work[0].rows_returned), (2, 1));
    let Shape::Spatial { after, .. } = &mut query.shape else { unreachable!() };
    *after = first.resume.clone();
    let (page, _) = driver.adapter_read(vec![query], Some(pinned), NoEvidence, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    let Answer::Ranked(last) = &page.answers[0].answer else { panic!("expected a spatial page") };
    assert_eq!(last.rows[0].0.0.id, b"second");
    assert!(last.resume.is_none());
}

#[tokio::test]
async fn covered_aggregate_work_reports_only_admitted_index_entries() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, Compare, Filter}, model::{IndexDef, IndexKind, Value}, query::{Answer, Group, Measure, Shape}};
    use rtdb_value::labels::ReaderScope;

    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    def.indexes.push(IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } });
    let (_cell, driver) = notes_table(definition, &[
        (b"moved", Some("x")), (b"moved", Some("y")), (b"deleted", Some("x")),
        (b"deleted", None), (b"kept", Some("y")), (b"other", Some("z")),
    ]).await;
    let mut grouped = notes_query(Shape::Aggregate {
        group_by: vec!["text".into()],
        measures: vec![Measure::Count, Measure::Min("text".into()), Measure::Max("text".into())],
    });
    grouped.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Lt, value: Value::Utf8("z".into()),
    });
    let mut filtered_count = notes_query(Shape::Count);
    filtered_count.predicate.filter = Some(Filter::In {
        column: Column::Field("text".into()), values: vec![Value::Utf8("x".into()), Value::Utf8("y".into())],
    });
    let (page, _) = driver.adapter_read(
        vec![notes_query(Shape::Count), grouped, filtered_count], None, NoEvidence, &ReaderScope::Unrestricted, &CancellationToken::new(),
        true,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Count(3));
    assert_eq!(page.answers[1].answer, Answer::Groups(vec![Group {
        key: vec![Value::Utf8("y".into())],
        measures: vec![Value::Int64(2), Value::Utf8("y".into()), Value::Utf8("y".into())],
    }]));
    assert_eq!(page.answers[2].answer, Answer::Count(2));
    assert_eq!(page.work.iter().map(|work| work.rows_examined).collect::<Vec<_>>(), [3, 2, 2]);
    assert!(page.work.iter().all(|work| work.access == rtdb_typed::read::AccessPath::OrderedIndexSeek));
}

#[tokio::test]
async fn a_typed_section_seek_matches_a_row_scan_at_the_same_cut() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{submit::Mutation, filter::{Column, Compare, Filter, OrderKey}, model::{IndexDef, IndexKind, Value}, query::Shape};

    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    def.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Ordered { columns: vec!["text".into()] },
    });
    let (_cell, driver) = notes_table(definition, &[
        (b"moved", Some("wanted")),
        (b"moved", Some("other")),
        (b"deleted", Some("wanted")),
        (b"deleted", None),
        (b"flushed", Some("wanted")),
        (b"live", Some("wanted")),
    ]).await;

    let cancel = CancellationToken::new();
    let (scan, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, NoEvidence, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, true).await.unwrap();
    for op in [Compare::Eq, Compare::Ge] {
        let filter = Filter::Compare {
            column: Column::Field("text".into()),
            op,
            value: Value::Utf8("wanted".into()),
        };
        let expected = answered_rows(&scan).0.into_iter().filter(|(row, _)| filter.matches(row)).collect::<Vec<_>>();
        let mut query = notes_rows(0, false, None);
        query.predicate.filter = Some(filter);
        let Shape::Rows { order, .. } = &mut query.shape else { unreachable!() };
        order.insert(0, OrderKey { column: Column::Field("text".into()), descending: false });
        let (seek, _) = driver.adapter_read(
            vec![query], Some(scan.cut.basis.position()), NoEvidence, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel,
            true,
        ).await.unwrap();
        let (hits, resume) = answered_rows(&seek);
        assert_eq!(hits, expected);
        assert_eq!(hits.iter().map(|(row, _)| row.id.as_slice()).collect::<Vec<_>>(), [b"flushed".as_slice(), b"live".as_slice()]);
        assert_eq!(resume, None);
        assert_eq!(seek.work[0].index.as_deref(), Some("by_text"));
        assert_eq!(seek.work[0].rows_examined, 2);
        assert!(seek.work[0].rows_examined < scan.work[0].rows_examined);
    }
}

#[tokio::test]
async fn typed_kept_total_keeps_the_count_after_the_erased_rows_are_flushed() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation};
    use rtdb_typed::{model::{IndexDef, IndexKind}, query::{Answer, Shape}};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    for (name, keeps_erased) in [("kept", true), ("ordinary", false)] {
        def.indexes.push(IndexDef {
            name: name.into(),
            kind: IndexKind::Total { group_by: Vec::new(), sums: Vec::new(), keeps_erased, overflow: Default::default(), on_expire: Default::default(), bound: None, },
        });
    }
    let mut row = note_write(b"erased", Some("sensitive"));
    let Mutation::Put { row: erased, .. } = &mut row else { unreachable!() };
    let units = BTreeSet::from([b"unit/unit".to_vec()]);
    erased.units.clone_from(&units);
    let before = submit_typed!(&writer, epoch, 1, vec![definition, row]).basis;
    cell.pass_writes();
    let erase = submit_typed!(&writer, epoch, 2, vec![Mutation::Erase(EraseUnits {
        units, permit: [7; 32], hold: None,
        requested_at: None,
    })]);
    assert!(matches!(erase.adapter, Some(Evidence::Applied { .. })));
    clock.fetch_add(61_000_000, Ordering::SeqCst);
    assert!(writer.flush().await.unwrap().is_some());

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let query = |index: &str| notes_query(Shape::Total { frame: None, index: index.into(), group: Vec::new() });
    let cancel = CancellationToken::new();
    let (page, _) = driver.adapter_read(
        vec![query("kept"), query("ordinary")], Some(erase.basis.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel,
        true,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
    assert_eq!(page.answers[1].answer, Answer::Total { count: 0, sums: Vec::new() });
    assert!(page.work.iter().all(|work| (work.rows_examined, work.index_entries, work.sections_read) == (0, 0, 0)));
    let (page, _) = driver.adapter_read(
        vec![query("kept")], Some(before.position()), NoEvidence, &ReaderScope::Unrestricted, &cancel,
        true,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Total { count: 0, sums: Vec::new() });
    assert_eq!((page.work[0].rows_examined, page.work[0].index_entries, page.work[0].sections_read), (0, 0, 0));
}

#[tokio::test]
async fn typed_read_work_uses_the_family_erase_mask_at_a_retained_cut() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut sensitive = note_write(b"erased", Some("sensitive"));
    let Mutation::Put { row, .. } = &mut sensitive else { unreachable!() };
    let units = BTreeSet::from([b"unit/unit".to_vec()]);
    row.units.clone_from(&units);
    let at = submit_typed!(&writer, epoch, 1, vec![notes_definition(), sensitive, note_write(b"surviving", Some("live"))]).basis.position();
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = ReaderScope::Unrestricted;
    let queries = vec![notes_rows(0, false, None)];
    let (before, _) = driver.adapter_read(queries.clone(), Some(at), NoEvidence, &scope, &cancel, true).await.unwrap();
    assert_eq!((before.work[0].rows_examined, before.work[0].rows_returned), (2, 2));
    drop(before);
    let request = typed_submit(driver.database_id(), 2, vec![Mutation::Erase(EraseUnits { units, permit: [7; 32], hold: None, requested_at: None })]);
    cell.pass_writes();
    let erased = driver.adapter_submit(epoch, [4; 32], request,
        None, DecisionVisibility::unrestricted(), &cancel).await.unwrap().0;
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })));

    let (after, _) = driver.adapter_read(queries, Some(at), NoEvidence, &scope, &cancel, true).await.unwrap();
    assert_eq!(after.cut.basis.position(), at);
    assert_eq!((after.work[0].rows_examined, after.work[0].rows_returned), (1, 1));
    let (rows, _) = answered_rows(&after);
    assert_eq!(rows[0].0.id, b"surviving");
}

/// The body of a held answer names the units of the rows that the answer read by a plain digest, and the places of its query as
/// they are. It is stored under a key of the lineage, and the pass of an erase that reaches the answer takes it away.
#[tokio::test]
async fn a_held_answer_names_its_units_and_places_under_a_key_alone() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{query::{Answer, Shape}, submit::{EraseUnits, Evidence, Mutation}};
    use rtdb_value::unit_digest::UnitDigest;

    const NAME: &[u8] = b"ann.example@mail.example";
    const PLACE: &[u8] = b"the place of one person";

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut note = note_write(b"note", Some("text"));
    let Mutation::Put { row, .. } = &mut note else { unreachable!() };
    row.place = PLACE.to_vec();
    row.units = BTreeSet::from([NAME.to_vec()]);
    submit_typed!(&writer, epoch, 1, vec![notes_definition(), note]);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();

    let address = UnitDigest::of(NAME).0;
    // A row unit is sealed, so what it gives was opened with its key.
    let in_the_clear = async |needle: &[u8]| {
        cell.objects_holding(needle).await.into_iter().filter(|object| !object.starts_with("~objects/")).collect::<Vec<_>>()
    };
    assert!(in_the_clear(&address).await.is_empty() && in_the_clear(PLACE).await.is_empty(), "no answer is held");

    let mut query = notes_query(Shape::Count);
    query.predicate.places = BTreeSet::from([PLACE.to_vec()]);
    let (mut page, _) = driver.adapter_read(vec![query], None, AdapterReadEvidence::None, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Count(1));
    let observation = page.recorded_answers[0].clone().unwrap();
    page.hold_answer(&driver.read_tokens(), &observation).await.unwrap();
    let held = async || {
        let prefix = rtdb_reclaim_ledger::held_answers::HeldAnswers::prefix(id).unwrap().into_key();
        cell.store().list(Some(&prefix)).await.unwrap().len()
    };
    assert_eq!(held().await, 1, "the answer is held");
    assert!(in_the_clear(&address).await.is_empty() && in_the_clear(PLACE).await.is_empty(), "and nobody reads it without the key");
    drop(page);

    let erase = Mutation::Erase(EraseUnits { units: BTreeSet::from([NAME.to_vec()]), permit: [7; 32], hold: None, requested_at: None });
    cell.pass_writes();
    let erased = driver.adapter_submit(epoch, [4; 32], typed_submit(driver.database_id(), 2, vec![erase]), None,
        DecisionVisibility::unrestricted(), &cancel).await.unwrap().0;
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })));
    cell.collector().run_erasures(id).await.unwrap();
    assert_eq!(held().await, 0, "the pass retires the answer");
}

#[tokio::test]
async fn typed_decimal_totals_apply_overflow_after_signed_sections_and_places_are_combined() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value}, query::{Answer, Shape}, submit::{Evidence, Mutation, Term}};
    use rtdb_index::total::Overflow;
    use rtdb_value::{error::{IncorrectKind, Kind}, labels::ReaderScope};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.columns.push(ColumnDef {
        name: "amount".into(), ty: ColumnType::Decimal { precision: 38, scale: 2 }, nullable: true, backfill: None,
    });
    for (name, overflow) in [("strict", Overflow::Refuse), ("clamped", Overflow::Clamp)] {
        definition.indexes.push(IndexDef {
            name: name.into(),
            kind: IndexKind::Total { group_by: vec!["text".into()], sums: vec!["amount".into()], keeps_erased: false, overflow, on_expire: Default::default(), bound: None, },
        });
    }
    let installed = submit_typed!(&writer, epoch, 0, vec![Mutation::Define(definition)]);
    assert!(matches!(installed.adapter, Some(Evidence::Applied { .. })));
    let put = |id: &[u8], place: &[u8], group: &str, unscaled: Option<i128>| {
        let mut op = note_write(id, Some(group));
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("amount".into(), Term::Value(unscaled.map_or(Value::Null, |unscaled| Value::Decimal { scale: 2, unscaled })));
        op
    };
    let large = 10i128.pow(38) - 1;
    clock.advance_by(10);
    let overflowing = submit_typed!(&writer, epoch, 1, vec![
        put(b"a", b"public", "sales", Some(large)), put(b"b", b"public", "sales", Some(large)),
        put(b"c", b"public", "returns", Some(-large)), put(b"d", b"public", "returns", Some(-large)),
    ]);
    assert!(matches!(overflowing.adapter, Some(Evidence::Applied { .. })));
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    let offset = submit_typed!(&writer, epoch, 2, vec![
        put(b"a", b"west", "sales", Some(-large)), put(b"c", b"west", "returns", Some(large)),
    ]);
    assert!(matches!(offset.adapter, Some(Evidence::Applied { .. })));
    clock.advance_by(10);
    let retracted = submit_typed!(&writer, epoch, 3, vec![put(b"b", b"public", "sales", None)]);
    assert!(matches!(retracted.adapter, Some(Evidence::Applied { .. })));

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = ReaderScope::Unrestricted;
    let total = |index: &str, group: &str| {
        let mut query = notes_query(Shape::Total { frame: None, index: index.into(), group: vec![Value::Utf8(group.into())] });
        query.predicate.places.insert(b"west".to_vec());
        query
    };
    for (group, exact, clamped) in [("sales", large, i128::MAX), ("returns", -large, i128::MIN)] {
        let early = Some(overflowing.basis.position());
        let report = rtdb_typed::read::ReadReport::from(true);
        let error = driver.adapter_read(vec![total("strict", group)], early, NoEvidence, &scope, &cancel, report.clone()).await.err().unwrap();
        assert_eq!(error.kind, Kind::Incorrect(IncorrectKind::NumericValueOutOfRange));
        let work = report.refused();
        assert_eq!(work.len(), 1);
        assert_eq!(work[0].access, rtdb_typed::read::AccessPath::Total);
        assert_eq!((work[0].rows_examined, work[0].rows_returned), (2, 0));
        let (page, _) = driver.adapter_read(vec![total("clamped", group)], early, NoEvidence, &scope, &cancel, false).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Total { count: 2, sums: vec![clamped] });
        let (page, _) = driver.adapter_read(
            vec![total("strict", group)], Some(offset.basis.position()), NoEvidence, &scope, &cancel,
            false,
        ).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Total { count: 3, sums: vec![exact] });
    }
    let (page, _) = driver.adapter_read(
        vec![total("strict", "sales")], Some(retracted.basis.position()), NoEvidence, &scope, &cancel,
        false,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Total { count: 3, sums: vec![0] });
}

#[tokio::test]
async fn typed_totals_use_signed_sections_at_historical_and_current_cuts() {
    use {rtdb_typed::read::AdapterOrigin, rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence};
    use rtdb_typed::{submit::{Evidence, Mutation, Term}, model::{ColumnDef, ColumnType, IndexDef, IndexKind, Row, ValidTime, Value}, query::{Answer, Projection, Shape, Staged}};
    use rtdb_value::labels::{LabelScope, ReaderScope};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: true, backfill: None });
    def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    def.indexes.push(IndexDef {
        name: "total_by_text".into(),
        kind: IndexKind::Total { group_by: vec!["text".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
    });
    def.indexes.push(IndexDef {
        name: "total_by_text_label".into(),
        kind: IndexKind::Total { group_by: vec!["text".into(), "label".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None, },
    });
    def.indexes.push(IndexDef {
        name: "search".into(),
        kind: IndexKind::Text { column: "text".into(), analyzer: "english_stop".to_owned().try_into().unwrap(), filter_fields: Vec::new() },
    });
    let installed = submit_typed!(&writer, epoch, 0, vec![definition]);
    assert!(matches!(installed.adapter, Some(Evidence::Applied { .. })));
    let declared = writer.transact(single(81, CatalogEffect::Declare {
        table: notes().table_ref(), change: fixtures::fold::label_visibility("label"),
    })).await.unwrap();
    assert_eq!(declared.outcome, Outcome::Then);
    let put = |id: &[u8], place: &[u8], group: &str, amount, label| {
        let mut op = note_write(id, Some(group));
        let Mutation::Put { row, .. } = &mut op else { unreachable!() };
        row.place = place.to_vec();
        row.columns.insert("amount".into(), Term::Value(amount));
        row.columns.insert("label".into(), Term::Value(Value::Binary(vec![label])));
        op
    };
    let at = submit_typed!(&writer, epoch, 1, vec![
        put(b"a", b"public", "picked", Value::Int64(i64::MAX), 1),
        put(b"b", b"public", "picked", Value::Int64(i64::MAX), 2),
        put(b"nullable", b"public", "picked", Value::Null, 2),
        put(b"other-place", b"other", "picked", Value::Int64(19), 1),
    ]);
    assert!(matches!(at.adapter, Some(Evidence::Applied { .. })));
    clock.advance_by(61_000_000);
    assert!(writer.flush().await.unwrap().is_some());
    let head = submit_typed!(&writer, epoch, 2, vec![
        put(b"a", b"public", "elsewhere", Value::Int64(19), 2),
        note_write(b"b", None),
        put(b"live", b"public", "picked", Value::Int64(-4), 1),
    ]);
    assert!(matches!(head.adapter, Some(Evidence::Applied { .. })));
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let query = notes_query(Shape::Total { frame: None, index: "total_by_text".into(), group: vec![Value::Utf8("picked".into())] });
    let scoped = ReaderScope::scoped(LabelScope { read: BTreeSet::from([vec![1]]), write: BTreeSet::new() });
    for (cut, count, sum, scoped_sum) in [(at.basis, 3, 2 * i128::from(i64::MAX), i128::from(i64::MAX)), (head.basis, 2, -4, -4)] {
        for (scope, count, sum) in [
            (&ReaderScope::Unrestricted, count, sum),
            (&ReaderScope::PublicOnly, 0, 0),
            (&scoped, 1, scoped_sum),
        ] {
            let (page, _) = driver.adapter_read(vec![query.clone()], Some(cut.position()), NoEvidence, scope, &cancel, true).await.unwrap();
            assert_eq!(page.answers[0].answer, Answer::Total { count, sums: vec![sum] });
            assert_eq!(page.answers[0].section_footprint.as_ref().and_then(|footprint| footprint.derived.as_ref()).is_some(),
                scope != &ReaderScope::PublicOnly);
            assert_eq!(page.work[0].rows_examined, count);
            assert_eq!(page.work[0].index_entries, count);
            assert_eq!(page.work[0].sections_read, u64::from(count > 0));
        }
        let grouped = |label| notes_query(Shape::Total {
            frame: None,
            index: "total_by_text_label".into(), group: vec![Value::Utf8("picked".into()), Value::Binary(vec![label])],
        });
        let (page, _) = driver.adapter_read(
            vec![grouped(1), grouped(2)], Some(cut.position()), NoEvidence, &scoped, &cancel,
            false,
        ).await.unwrap();
        assert_eq!(page.answers[0].answer, Answer::Total { count: 1, sums: vec![scoped_sum] });
        assert_eq!(page.answers[1].answer, Answer::Total { count: 0, sums: vec![0] });
        for (answer, expected) in page.answers.iter().zip([1, 0]) {
            let mut ranges = 0;
            answer.section_footprint.as_ref().unwrap().derived.as_ref().unwrap().visit_ranges(|_, _| ranges += 1);
            assert_eq!(ranges, expected);
        }
    }
    let mut search = notes_query(Shape::Text {
        index: "search".into(), query: "picked".into(), project: Projection::All, limit: 3, after: None,
    });
    let (page, _) = driver.adapter_read(vec![search.clone()], Some(at.basis.position()), NoEvidence, &scoped, &cancel, true).await.unwrap();
    assert_eq!((page.work[0].rows_examined, page.work[0].rows_returned, page.work[0].ranked_candidates), (1, 1, 1));
    let Answer::Ranked(page) = &page.answers[0].answer else { panic!("expected text hits") };
    let hits = &page.rows;
    assert_eq!(hits.len(), 1);
    assert_eq!(hits[0].0.0.id, b"a");
    assert!((hits[0].1.0 - (1.0_f64 + 0.5 / 1.5).ln()).abs() < 1e-12);

    let staged = |id: &[u8], text: &str, label| Row {
        id: id.to_vec(),
        place: b"public".to_vec(),
        units: BTreeSet::new(),
        valid: ValidTime::ALWAYS,
        expires: None,
        columns: [
            ("text".into(), Value::Utf8(text.into())),
            ("label".into(), Value::Binary(vec![label])),
        ].into(),
    };
    search.staged = Staged::new(
        vec![staged(b"allowed", "picked picked", 1), staged(b"hidden", "picked", 2)],
        vec![(b"public".to_vec(), b"a".to_vec())],
    ).unwrap();
    for (scope, count) in [(&scoped, 1), (&ReaderScope::PublicOnly, 0)] {
        let (read, _) = driver.adapter_read(vec![search.clone()], Some(at.basis.position()), NoEvidence, scope, &cancel, false).await.unwrap();
        let Answer::Ranked(page) = &read.answers[0].answer else { panic!("expected text hits") };
        assert_eq!(page.rows.len(), count);
        assert_eq!(page.footprint.places, search.predicate.places);
        assert!(page.resume.is_none());
        if let [((row, origin), score)] = page.rows.as_slice() {
            assert_eq!(row.id.as_slice(), b"allowed");
            assert_eq!(*origin, AdapterOrigin::Staged);
            assert!((score.0 - (1.0_f64 + 0.5 / 1.5).ln() * 4.4 / 3.2).abs() < 1e-12);
        }
    }
}

/// R11 on a read at any cut (SHARD-v2 §6): a typed read answers a row only while it is live at the cut's own time. The
/// same `read_typed_at` serves a shard's head, an exact cut, a follower and a pinned cut's rows, so each hides a row its
/// cut's time has reached the expiry of, and an earlier cut still shows it.
#[tokio::test]
async fn a_typed_read_hides_a_row_expired_at_its_cut_time_and_an_earlier_cut_shows_it() {
    use rtdb_typed::submit::{Instant, Mutation, PutRow, Term};
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut lasting) = notes_definition() else { unreachable!("a definition") };
    lasting.expires = true;
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(lasting)]);
    let put = |id: &[u8], expires: Option<Instant>| Mutation::Put {
        table: notes(),
        row: PutRow {
            bound_debits: Default::default(),
            id: id.to_vec(),
            place: b"public".to_vec(),
            units: BTreeSet::new(),
            valid_from: None,
            valid_to: None,
            expires,
            columns: [("text".to_owned(), Term::Value(rtdb_typed::model::Value::Utf8("kept".into())))].into(),
        },
    };
    clock.advance_to(110);
    let short = submit_typed!(&writer, epoch, 1, vec![put(b"short", Some(Instant::At(150)))]);
    clock.advance_to(210);
    submit_typed!(&writer, epoch, 2, vec![put(b"plain", None)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();

    let ids = |read: &rtdb_database::feeds::AdapterRows| answered_rows(read).0.iter().map(|(row, _)| row.id.clone()).collect::<Vec<_>>();
    let (head, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, NoEvidence, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert!(head.cut.system_time.0 >= 150, "the head's cut is past the expiry");
    assert_eq!(ids(&head), vec![b"plain".to_vec()], "the head's cut hides the expired row");
    let (earlier, _) = driver.adapter_read(vec![notes_rows(0, false, None)], Some(short.basis.position()), NoEvidence, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert!(earlier.cut.system_time.0 < 150, "the earlier cut is before the expiry");
    assert_eq!(ids(&earlier), vec![b"short".to_vec()], "the earlier cut still shows the row");
}

#[tokio::test]
async fn a_follower_proves_the_exact_frame_applied_after_it_opened() {
    use rtdb_database::feeds::AdapterReadEvidence::Exact;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let define = typed_submit(writer.database_id(), 1, vec![notes_definition()]);
    let put = typed_submit(writer.database_id(), 2, vec![note_write(b"k", Some("after"))]);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    driver.adapter_submit(epoch, [4; 32], define, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    let follower = HostedDatabase::new(DatabaseHandle::follow(Arc::new(cell.reader(id).await)).await.unwrap(), Arc::clone(&cell.memory));

    clock.advance_by(10);
    let (receipt, frame) = driver.adapter_submit(epoch, [4; 32], put, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    let original = frame.unwrap();
    let position = receipt.basis.position();
    let until = follower.handle().monotonic().now().saturating_add(Duration::from_secs(10));
    follower.handle().admitted_head(position, until).await.unwrap();

    let (read, _) = follower.adapter_read(vec![notes_rows(1, false, None)], Some(position), Exact, &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(read.cut.basis, receipt.basis);
    assert_eq!(read.frame_digest, Some(original.digest()));
    assert_eq!(read.exact_seal.as_ref(), Some(&original.witness));
    assert_eq!(follower.adapter_exact_seal(position, &cancel).await.unwrap().as_ref(), Some(&original.witness));
    assert_eq!(follower.handle().adapter_cut_evidence(position).await.unwrap(), Some(original));
}

/// A merge under an erase leaves out what the erase hides, and a file that it did not read can still retract it. So a read
/// that waits for its head takes its masks after the wait: an erase and its merge that land meanwhile are in both.
#[tokio::test]
async fn a_bounded_follower_read_that_an_erase_and_its_merge_overtake_is_admitted_under_that_erase() {
    use rtdb_database::{ReadConsistency, feeds::AdapterReadEvidence::None as NoEvidence};
    use rtdb_typed::{model::{IndexDef, IndexKind}, query::{Answer, Shape}, submit::{EraseUnits, Evidence, Mutation}};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let scope = ReaderScope::Unrestricted;
    let submit = async |retry: u8, ops: Vec<Mutation>| {
        clock.advance_by(10);
        let request = typed_submit(driver.database_id(), retry, ops);
        let receipt = driver.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap().0;
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
        receipt.basis.position()
    };
    let units = BTreeSet::from([b"unit/subject".to_vec()]);
    let subject = |text| {
        let mut put = note_write(b"erased", Some(text));
        let Mutation::Put { row, .. } = &mut put else { unreachable!() };
        row.units = units.clone();
        put
    };
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.indexes.push(IndexDef {
        name: "all".into(),
        kind: IndexKind::Total { group_by: Vec::new(), sums: Vec::new(), keeps_erased: false, overflow: Default::default(), on_expire: Default::default(), bound: None },
    });
    submit(1, vec![Mutation::Define(definition)]).await;
    let written = submit(2, vec![subject("first"), note_write(b"kept", Some("kept"))]).await;
    seat.maintenance().retained_root(None).await.unwrap();
    let replaced = submit(3, vec![subject("second")]).await;

    let follower = HostedDatabase::new(DatabaseHandle::follow(Arc::new(cell.reader(id).await)).await.unwrap(), Arc::clone(&cell.memory));
    let handle = follower.handle();
    let until = handle.monotonic().now().saturating_add(Duration::from_secs(60));
    let lagging = handle.admitted_head(replaced, until).await.unwrap();
    let early = InflightBasis::of(&handle.admit_replica_read(&lagging, None).await.unwrap().mask(&lagging));

    let total = || notes_query(Shape::Total { index: "all".into(), group: Vec::new(), frame: None });
    let target = replaced + 32;
    let ReadConsistency::Bounded(bound) = ReadConsistency::of(None, None, Some(target)) else { panic!("a cut bounds the read") };
    let mut waiting = std::pin::pin!(follower.adapter_read_replica(vec![total()], bound, until, NoEvidence, &scope, &cancel, false));
    assert!(tokio::time::timeout(Duration::from_millis(500), &mut waiting).await.is_err(), "no write reached the cut yet");

    cell.pass_writes();
    submit(4, vec![Mutation::Erase(EraseUnits { units: units.clone(), permit: [7; 32], hold: None, requested_at: None })]).await;
    let table = notes().table_ref();
    let tainted = async || {
        let head = seat.maintenance().applied_head().await.unwrap();
        head.catalog().tries(&table).await.unwrap().files().iter().any(|file| file.tainted)
    };
    assert!(tainted().await, "a file still holds the erased row");
    rewrite_erasures(&cell, id, &seat).await;
    assert!(!tainted().await, "the merge left the erased row out");
    let mut retry = 5;
    while submit(retry, vec![note_write(b"kept", Some(&format!("kept {retry}")))]).await < target { retry += 1; }

    let read = waiting.await.unwrap();
    assert!(read.rows.cut.basis.position() >= target);
    assert_eq!(read.rows.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() });
    assert!(read.delivery.grant(&cancel).await.is_ok(), "the read holds the erase that its head was merged under");

    let late = InflightBasis::of(&handle.admit_replica_read(&lagging, None).await.unwrap().mask(&lagging));
    assert!(handle.check_current_family(&late, None).await.is_ok(), "an older head is admitted under the newer erase");
    assert_eq!(handle.check_current_family(&early, None).await.err().unwrap().code, rtdb_fold_core::errors::ERASED_SINCE_BASIS);
    for position in [written, replaced] {
        let (read, delivery) = follower.adapter_read(vec![total()], Some(position), NoEvidence, &scope, &cancel, false).await.unwrap();
        assert_eq!(read.answers[0].answer, Answer::Total { count: 1, sums: Vec::new() }, "the erased row is absent at {position} too");
        assert!(delivery.grant(&cancel).await.is_ok());
    }
}

#[tokio::test]
async fn an_exact_adapter_read_proves_a_cold_restore_marker() {
    use rtdb_database::feeds::AdapterReadEvidence::Exact;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    clock.advance_by(10);
    let kept = writer.transact(note(1, 1, "kept")).await.unwrap();
    clock.advance_by(10);
    writer.transact(note(2, 2, "undone")).await.unwrap();
    let parked = writer.park_cold().await.unwrap();
    let cold = writer.seal_parked(parked).await.unwrap();
    let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
    let restorer = cell.storage().reader_database(id).await.unwrap();
    let (restored, _) = restorer.restore_cold(&log, kept.system_time, cold.version).await.unwrap();
    let marker = restored.value.recorded().0;
    assert!(marker > cold.value.recorded().0);

    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let (read, _) = reader.adapter_read(vec![], Some(marker), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    let seal = read.exact_seal.unwrap();
    assert!(read.frame_digest.is_some());
    assert_eq!(seal.genesis.base.0, marker);
    assert!(seal.seal.unwrap().verifies_batch(&seal.genesis.header()));
    assert_eq!(reader.adapter_exact_seal(marker, &cancel).await.unwrap(), Some(seal));
    let (read, _) = reader.adapter_read(vec![], Some(kept.basis.position()), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert!(read.exact_seal.is_some());
}

#[tokio::test]
async fn an_adapter_read_reports_an_order_time_that_no_restore_or_reopening_lowers() {
    use rtdb_database::feeds::AdapterReadEvidence;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    clock.advance_by(10);
    let kept = writer.transact(note(1, 1, "kept")).await.unwrap();
    clock.advance_by(10);
    let undone = writer.transact(note(2, 2, "undone")).await.unwrap();
    assert!(kept.system_time < undone.system_time);

    let cancel = CancellationToken::new();
    let read = |at| {
        let (cell, cancel) = (&cell, &cancel);
        async move {
            let reader = HostedDatabase::new(DatabaseHandle::open(Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
            let (read, _) = reader.adapter_read(vec![], at, AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, cancel, false).await.unwrap();
            (read.cut.system_time, read.order_time.unwrap().timestamp())
        }
    };
    let (data, before) = read(Some(kept.basis.position())).await;
    assert_eq!(data, kept.system_time);
    assert!(before >= undone.system_time);

    clock.advance_by(10);
    writer.restore_to(kept.system_time).await.unwrap();
    let (data, restored) = read(None).await;
    assert_eq!(data, kept.system_time);
    assert!(restored >= before);

    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    let (data, reopened) = read(None).await;
    assert_eq!(data, kept.system_time);
    assert!(reopened >= restored);
}

#[tokio::test]
async fn adapter_readback_keeps_exact_rows_and_receipt_across_a_pinned_segment_drop() {
    use rtdb_database::feeds::AdapterReadEvidence::Exact;
    use rtdb_typed::submit::Evidence;
    use rtdb_value::coord::Version;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    writer.set_history_window(Duration::from_micros(1_500)).await.unwrap();
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let request = |retry, text: &str| typed_submit(writer.database_id(), retry, vec![note_write(b"k", Some(text))]);
    let defined = typed_submit(writer.database_id(), 9, vec![notes_definition()]);
    let initial = request(1, "one");
    let second = request(2, "two");
    let third = request(3, "three");
    let fourth = request(4, "four");
    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let principal = [4; 32];
    driver.adapter_submit(epoch, principal, defined, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    let (first, original) = driver.adapter_submit(epoch, principal, initial.clone(), None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    let Some(Evidence::Applied { batch_digest, .. }) = &first.adapter else { panic!("the batch applied") };
    let position = first.basis.position();
    let query = || vec![notes_rows(1, false, None)];
    let (live, _) = driver.adapter_read(query(), Some(position), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(first.system_time, live.cut.system_time);
    let live_digest = live.frame_digest.expect("the committed frame has a digest");
    assert_ne!(live_digest, *batch_digest);
    let original = original.expect("an Exact submit carries its own frame");
    original.verify().expect("the frame opens under its batch's original seal");
    assert_eq!(original.digest(), live_digest, "the reply proves the frame a read at its cut names");
    let original_seal = Some(original.witness.clone());
    assert_eq!(driver.adapter_exact_seal(position, &cancel).await.unwrap(), original_seal);
    assert_eq!(live.exact_seal, original_seal);
    seat.maintenance().flush().await.unwrap();
    seat.handle().pin_time("original", first.system_time, Timestamp(10_000)).await.unwrap();

    clock.advance_to(1_000);
    driver.adapter_submit(epoch, principal, second, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
    let segment = log.head().await.unwrap().value.segment().unwrap();
    let cold = seat.maintenance().park_cold().await.unwrap();
    assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_ok());
    let named = log.name_checkpoint(cold.value.checkpoint().unwrap(), cell.storage().parent_roots().as_ref()).await.unwrap();
    log.maintenance.drop_segment(&segment, &named).await.unwrap();
    assert!(log.segments.read(&segment, segment.genesis.base, 1).await.is_err());

    let mut writer = cell.writer(id, 2).await;
    let next_epoch = writer.adapter_writer().await.unwrap().epoch;
    let reopened_seat = Seat::new(writer);
    let reopened = HostedDatabase::new(Arc::clone(reopened_seat.handle()), Arc::clone(&cell.memory));
    let (replay, seal) = reopened.adapter_submit(next_epoch, principal, initial.clone(), None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    // The receipt no longer carries a replay flag: a replay is the first receipt again.
    assert_eq!((replay.basis, replay.adapter), (first.basis, first.adapter.clone()));
    assert_eq!(seal, Some(original), "a retry after the drop returns the original frame and seal from the archive");

    let (read, _) = reopened.adapter_read(query(), Some(position), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(read.frame_digest, Some(live_digest));
    assert_eq!(read.exact_seal, original_seal);
    assert_eq!(note_text(&answered_rows(&read).0[0].0), Some("one"));

    clock.advance_to(2_000);
    let (third, _) = reopened.adapter_submit(next_epoch, principal, third, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    // Retry expiry uses keeper time folded by a Beacon, and the sample must exceed the data head.
    clock.advance_to(third.system_time.0 + 1);
    tokio::time::sleep(Duration::from_secs(1)).await;
    assert!(reopened_seat.advance_idle_owner_time(third.basis.version(), Version(u64::MAX)).await.unwrap().is_some());
    let (expired, seal) = reopened.adapter_submit(next_epoch, principal, initial, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    assert!(matches!(expired.adapter, Some(Evidence::Unrecorded(rtdb_typed::submit::Refusal::KeyExpired))), "{:?}", expired.adapter);
    assert!(seal.is_none());
    let (pinned, _) = reopened.adapter_read(query(), Some(position), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(pinned.exact_seal, original_seal);
    assert_eq!(note_text(&answered_rows(&pinned).0[0].0), Some("one"));

    reopened_seat.handle().release_pin("original").await.unwrap();
    clock.advance_to(3_000);
    reopened.adapter_submit(next_epoch, principal, fourth, None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    reopened_seat.maintenance().flush().await.unwrap();
    let refused = reopened.adapter_read(query(), Some(position), Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.err().unwrap();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_RETIRED);
}

#[tokio::test]
async fn an_answer_guard_replays_the_indexed_place_set_at_the_writer() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        filter::{Filter, IndexedMembership, MembershipRegistry, MembershipSelector},
        model::{IndexDef, IndexKind, TableName, Value},
        query::{Answer, Projection, Shape},
        submit::{Evidence, Instant, Mutation, Refusal},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let registry = TableName::new("app", "registry").unwrap();
    let define = |table| {
        let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
        def.valid_mode = (table == registry).into();
        def.table = table;
        let mut fields = vec!["text".into()];
        if def.valid_time() {
            use rtdb_typed::model::{ColumnDef, ColumnType};
            def.columns.push(ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
            fields.push("member".into());
        }
        def.indexes = vec![IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: fields } }];
        if !def.valid_time() {
            def.indexes.push(IndexDef {
                name: "words".into(),
                kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: Vec::new() },
            });
        }
        Mutation::Define(def)
    };
    let member = |place: &[u8]| {
        let Mutation::Put { table, mut row } = note_write(b"note", Some("visible")) else { unreachable!() };
        row.place = place.to_vec();
        Mutation::Put { table, row }
    };
    let grant = |place: &[u8], group: &str| {
        use rtdb_typed::submit::Term;
        let id = [b"grant-".as_slice(), place].concat();
        let Mutation::Put { mut row, .. } = note_write(&id, Some(group)) else { unreachable!() };
        row.place = b"grants".to_vec();
        row.columns.insert("member".into(), Term::Value(Value::Binary(place.to_vec())));
        row.valid_from = Some(Instant::At(10));
        row.valid_to = Some(Instant::At(50));
        Mutation::Put { table: registry.clone(), row }
    };
    let a = b"tenant\0a";
    let b = b"tenant\0b";
    let installed = submit_typed!(&writer, epoch, 1, vec![define(notes()), define(registry.clone()),
        member(a), member(b), grant(a, "cleared"), grant(b, "other")]);
    assert!(matches!(installed.adapter, Some(Evidence::Applied { .. })));
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let mut query = notes_query(Shape::Count);
    query.predicate.places.clear();
    query.predicate.families.insert(b"tenant".to_vec());
    query.predicate.filter = Some(Filter::PlaceSet {
        membership: IndexedMembership {
            registry: MembershipRegistry {
                table: registry.clone(), index: "by_text".into(), place: b"grants".to_vec(),
                valid: Some(rtdb_typed::filter::ValidSelect::At(25)), member_column: "member".into(),
            },
            selector: MembershipSelector::Range {
                lower: Some(vec![Value::Utf8("cleared".into())]),
                upper: Some(vec![Value::Utf8("other".into())]),
            },
        },
        residual: None,
    });
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let (mut page, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Count(1));
    let since = page.cut.basis.position();
    let observation = page.recorded_answers[0].clone().unwrap();
    let sealed = page.hold_answer(&driver.read_tokens(), &observation).await.unwrap();
    let submit = |request| driver.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel);
    let check = |retry, guard| {
        let mut request = typed_submit(driver.database_id(), retry, Vec::new());
        request.guards.push(guard);
        request
    };
    let absent = rtdb_typed::submit::Guard::Absent { predicate: query.predicate.clone() };
    let unchanged = rtdb_typed::submit::Guard::Unchanged { predicate: query.predicate.clone(), since };
    let (present, _) = submit(check(8, absent.clone())).await.unwrap();
    assert!(matches!(present.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    let (checked, _) = submit(check(9, unchanged.clone())).await.unwrap();
    assert!(matches!(checked.adapter, Some(Evidence::Validated { .. })));
    let ranked = rtdb_typed::query::Query {
        shape: Shape::Text { index: "words".into(), query: "visible".into(), project: Projection::All, limit: 1, after: None },
        ..query
    };
    let (mut page, _) = driver.adapter_read(vec![ranked.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(initial) = &page.answers[0].answer else { panic!("expected a ranked page"); };
    assert_eq!(initial.rows[0].0.0.place, a);
    let recorded = page.recorded_answers[0].clone().unwrap();
    let ranked_seal = page.hold_answer(&driver.read_tokens(), &recorded).await.unwrap();
    let (equal, _) = submit(check(6, ranked_seal.clone().guard())).await.unwrap();
    assert!(matches!(equal.adapter, Some(Evidence::Validated { .. })));

    submit(typed_submit(driver.database_id(), 2, vec![grant(a, "other"), grant(b, "cleared")])).await.unwrap();
    let (changed, _) = submit(check(10, unchanged)).await.unwrap();
    assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    let (equal, _) = submit(check(3, sealed.clone().guard())).await.unwrap();
    assert!(matches!(equal.adapter, Some(Evidence::Validated { .. })));
    let (changed, _) = submit(check(7, ranked_seal.guard())).await.unwrap();
    assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    submit(typed_submit(driver.database_id(), 4, vec![grant(b, "other")])).await.unwrap();
    let (empty, _) = submit(check(11, absent)).await.unwrap();
    assert!(matches!(empty.adapter, Some(Evidence::Validated { .. })));
    let (changed, _) = submit(check(5, sealed.guard())).await.unwrap();
    assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
}

/// Another query of the batch reads the same table at a place or a valid time where a dependency of the first has no
/// row. Its bounds must not prune the page that holds that dependency: the recorded answer would lack the row's erasure
/// unit, and a later erase of the unit would leave the held answer standing.
#[tokio::test]
async fn a_batch_never_prunes_what_a_recorded_answer_depends_on() {
    use rtdb_database::feeds::AdapterReadEvidence::None as NoEvidence;
    use rtdb_typed::{
        filter::{Column, Compare, Filter, IndexedMembership, MembershipRegistry, MembershipSelector, ValidSelect},
        model::{ColumnDef, ColumnType, IndexDef, IndexKind, TableName, Value},
        query::{Answer, Projection, Query, Shape},
        submit::{EraseUnits, Evidence, Instant, Mutation, Term},
    };
    use rtdb_value::{labels::ReaderScope, unit_digest::UnitDigest};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let registry = TableName::new("app", "registry").unwrap();
    let Mutation::Define(mut data) = notes_definition() else { unreachable!() };
    let mut grants = data.clone();
    data.indexes = vec![
        IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into()] } },
        IndexDef { name: "words".into(),
            kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: Vec::new() } },
    ];
    grants.table = registry.clone();
    grants.valid_mode = true.into();
    grants.columns.push(ColumnDef { name: "member".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
    grants.indexes = vec![IndexDef { name: "by_text".into(), kind: IndexKind::Ordered { columns: vec!["text".into(), "member".into()] } }];
    submit_typed!(&writer, epoch, 0, vec![Mutation::Define(data), Mutation::Define(grants)]);

    let place = b"tenant\0a";
    let note = |id: &[u8], unit: &[u8]| {
        let Mutation::Put { table, mut row } = note_write(id, Some("visible")) else { unreachable!() };
        row.place = place.to_vec();
        row.units = [unit.to_vec()].into();
        Mutation::Put { table, row }
    };
    let grant = |id: &[u8], group: &str, unit: &[u8]| {
        let Mutation::Put { mut row, .. } = note_write(id, Some(group)) else { unreachable!() };
        row.place = b"grants".to_vec();
        row.units = [unit.to_vec()].into();
        row.columns.insert("member".into(), Term::Value(Value::Binary(place.to_vec())));
        row.valid_from = Some(Instant::At(10));
        row.valid_to = Some(Instant::At(50));
        Mutation::Put { table: registry.clone(), row }
    };
    // Two files of each table, so that a compaction writes the page summaries a read prunes by.
    submit_typed!(&writer, epoch, 1, vec![note(b"note", b"note-unit"), grant(b"grant", "cleared", b"grant-unit")]);
    clock.advance_by(61_000_000);
    writer.flush().await.unwrap().unwrap();
    submit_typed!(&writer, epoch, 2, vec![note(b"other", b"other-unit"), grant(b"other", "unrelated", b"other-unit")]);
    clock.advance_by(61_000_000);
    writer.flush().await.unwrap().unwrap();
    cell.logs().compact_all(id, &writer).await.unwrap();

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let mut members = notes_query(Shape::Count);
    members.predicate.places.clear();
    members.predicate.families.insert(b"tenant".to_vec());
    members.predicate.filter = Some(Filter::PlaceSet {
        membership: IndexedMembership {
            registry: MembershipRegistry {
                table: registry.clone(), index: "by_text".into(), place: b"grants".to_vec(),
                valid: Some(ValidSelect::At(25)), member_column: "member".into(),
            },
            selector: MembershipSelector::Group(vec![Value::Utf8("cleared".into())]),
        },
        residual: None,
    });
    let mut counted = notes_query(Shape::Count);
    counted.predicate.places = BTreeSet::from([place.to_vec()]);
    counted.predicate.filter = Some(Filter::Compare {
        column: Column::Field("text".into()), op: Compare::Eq, value: Value::Utf8("visible".into()),
    });
    let elsewhere = |mut query: Query, at: &[u8], valid| {
        query.predicate.places = BTreeSet::from([at.to_vec()]);
        query.predicate.valid = valid;
        query
    };
    let grants_at = |at: &[u8], valid| {
        let mut query = elsewhere(notes_rows(1, false, None), at, valid);
        query.predicate.table = registry.clone();
        query
    };
    let ranked = notes_query(Shape::Text {
        index: "words".into(), query: "visible".into(), project: Projection::All, limit: 1, after: None,
    });
    let read = |queries| driver.adapter_read(queries, None, NoEvidence, &scope, &cancel, false);
    let mut held = Vec::new();
    for (query, companion, unit) in [
        (&members, grants_at(b"elsewhere", ValidSelect::At(25)), b"grant-unit".as_slice()),
        (&members, grants_at(b"grants", ValidSelect::At(100)), b"grant-unit".as_slice()),
        (&counted, elsewhere(ranked, b"elsewhere", ValidSelect::All), b"note-unit".as_slice()),
    ] {
        let (alone, _) = read(vec![query.clone()]).await.unwrap();
        let expected = alone.recorded_answers[0].as_ref().unwrap().erasure();
        assert!(expected.intersects(|held| *held == UnitDigest::of(unit), |_, _| false));
        for (queries, at) in [(vec![query.clone(), companion.clone()], 0), (vec![companion, query.clone()], 1)] {
            let (mut page, _) = read(queries).await.unwrap();
            assert_eq!(page.answers[at].answer, Answer::Count(2));
            let recorded = page.recorded_answers[at].clone().unwrap();
            assert_eq!(recorded.erasure(), expected, "a companion query removed a dependency of query {at}");
            held.push((page.hold_answer(&driver.read_tokens(), &recorded).await.unwrap(), unit));
        }
    }

    let submit = |request| driver.adapter_submit(
        epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel,
    );
    let mut retry = 10;
    let mut guarded = |answer: &rtdb_typed::recorded_answer::AnswerObservation| {
        retry += 1;
        let mut request = typed_submit(driver.database_id(), retry, Vec::new());
        request.guards.push(answer.clone().guard());
        request
    };
    for (answer, _) in &held {
        let (standing, _) = submit(guarded(answer)).await.unwrap();
        assert!(matches!(standing.adapter, Some(Evidence::Validated { .. })), "{:?}", standing.adapter);
    }
    for (erased, unit) in [(3, b"grant-unit".as_slice()), (4, b"note-unit".as_slice())] {
        cell.pass_writes();
        submit(typed_submit(driver.database_id(), erased, vec![
            Mutation::Erase(EraseUnits { units: [unit.to_vec()].into(), permit: [5; 32], hold: None, requested_at: None }),
        ])).await.unwrap();
        for (answer, _) in held.iter().filter(|(_, depends)| *depends == unit) {
            let outcome = submit(guarded(answer)).await;
            assert!(!matches!(&outcome, Ok((receipt, _)) if matches!(receipt.adapter, Some(Evidence::Validated { .. }))),
                "an erased dependency left a held answer standing");
        }
    }
}

#[tokio::test]
async fn a_text_answer_guard_replays_the_signed_ranked_continuation() {
    check_text_answer_guard_ranked_continuation(false).await;
}

#[tokio::test]
async fn a_text_answer_guard_replays_the_signed_ranked_continuation_at_a_fixed_valid_instant() {
    check_text_answer_guard_ranked_continuation(true).await;
}

async fn check_text_answer_guard_ranked_continuation(uses_valid_time: bool) {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        filter::ValidSelect,
        model::{IndexDef, IndexKind}, query::{Answer, Projection, Shape},
        submit::{Evidence, Instant, Mutation, Refusal},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (uses_valid_time).into();
    definition.indexes = vec![IndexDef {
        name: "words".into(), kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: Vec::new() },
    }];
    let note = |id: &[u8], text: &str, from| {
        let Mutation::Put { table, mut row } = note_write(id, Some(text)) else { unreachable!() };
        if uses_valid_time {
            row.valid_from = Some(Instant::At(from));
            row.valid_to = Some(Instant::At(from + 10));
        }
        Mutation::Put { table, row }
    };
    let installed = submit_typed!(&writer, epoch, 1, vec![Mutation::Define(definition),
        note(b"a", "fox", 10), note(b"b", "fox", 10), note(b"c", "fox", 10)]);
    assert!(matches!(installed.adapter, Some(Evidence::Applied { .. })));
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::Text { index: "words".into(), query: "fox".into(), project: Projection::All, limit: 1, after: None });
    if uses_valid_time { query.predicate.valid = ValidSelect::At(15); }
    let (page, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(first) = &page.answers[0].answer else { panic!("expected a ranked text page") };
    assert_eq!((first.rows[0].0).0.id.as_slice(), b"a");
    let Shape::Text { after, .. } = &mut query.shape else { unreachable!() };
    *after = first.resume.clone();
    assert!(after.is_some());
    let (mut page, _) = driver.adapter_read(vec![query.clone()], Some(page.cut.basis.position()), AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    let Answer::Ranked(second) = &page.answers[0].answer else { panic!("expected a ranked text continuation") };
    assert_eq!((second.rows[0].0).0.id.as_slice(), b"b");
    let observed = page.recorded_answers[0].clone().unwrap();
    let sealed = page.hold_answer(&driver.read_tokens(), &observed).await.unwrap();
    let follower = HostedDatabase::new(DatabaseHandle::follow(Arc::new(cell.reader(id).await)).await.unwrap(), Arc::clone(&cell.memory));
    let until = follower.handle().monotonic().now().saturating_add(Duration::from_secs(10));
    follower.handle().admitted_head(page.cut.basis.position(), until).await.unwrap();
    let head = follower.adapter_witness_head().await.unwrap();
    let mut charge = cell.memory.reserve(0).unwrap();
    let (witness, _) = follower.read_tokens().open_held_answer_witness(
        &sealed.sealed, Some(&sealed.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
    ).await.unwrap();
    assert_eq!(witness.cut(), observed.witness().cut());
    let submit = |request| driver.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel);
    let check = |retry| {
        let mut request = typed_submit(driver.database_id(), retry, Vec::new());
        request.guards.push(sealed.clone().guard());
        request
    };
    submit(typed_submit(driver.database_id(), 2, vec![note(b"a", "fox", 10), note(b"b", "fox", 10)])).await.unwrap();
    if uses_valid_time {
        submit(typed_submit(driver.database_id(), 6, vec![note(b"b", "owl", 20)])).await.unwrap();
    }
    assert!(matches!(submit(check(3)).await.unwrap().0.adapter, Some(Evidence::Validated { .. })));
    // Disturb the corpus enough to pass the published count's drift band.
    submit(typed_submit(driver.database_id(), 4, vec![
        note(b"outside", "owl", 10),
        note(b"also-outside", "hare", 10),
    ])).await.unwrap();
    assert!(matches!(submit(check(5)).await.unwrap().0.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
}

#[tokio::test]
async fn vector_and_fused_guards_replay_scored_pages_and_serving_evidence() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, F32, F64, IndexDef, IndexKind, Value},
        query::{Answer, Nearness, Projection, Shape},
        submit::{Evidence, Mutation, Refusal, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![
        IndexDef { name: "words".into(), kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: Vec::new() } },
        IndexDef { name: "vectors".into(), kind: IndexKind::Vector {
            column: "embedding".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default(),
        } },
    ];
    let row = |id, text, x, y| {
        let Mutation::Put { table, mut row } = note_write(id, Some(text)) else { unreachable!() };
        row.columns.insert("embedding".into(), Term::Value(Value::Vector(vec![F32(x), F32(y)])));
        Mutation::Put { table, row }
    };
    submit_typed!(&writer, epoch, 1, vec![Mutation::Define(def), row(b"a", "fox", 1.0, 0.0), row(b"b", "fox", 1.0, 1.0), row(b"c", "fox", 0.0, 1.0)]);
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let vector = vec![F32(1.0), F32(0.0)];
    let near = Some(Nearness::Approximate { recall: F64(0.9) });
    let mut observations = Vec::new();
    for shape in [
        Shape::Vector { index: "vectors".into(), vector: vector.clone(), near, project: Projection::All, limit: 1, after: None, within: None },
        notes_fusion("words", "vectors", vector, near),
    ] {
        let mut query = notes_query(shape);
        let (page, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        let after = match &page.answers[0].answer {
            Answer::Nearest { page, .. } => page.resume.clone(),
            Answer::Fused { page, .. } => page.resume.clone(),
            _ => panic!("expected a ranked page"),
        };
        assert!(after.is_some());
        match &mut query.shape {
            Shape::Vector { after: place, .. } | Shape::Fuse { after: place, .. } => *place = after,
            _ => unreachable!(),
        }
        let (mut page, _) = driver.adapter_read(vec![query.clone()], Some(page.cut.basis.position()), AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        let answer = page.recorded_answers[0].clone().unwrap();
        observations.push(page.hold_answer(&driver.read_tokens(), &answer).await.unwrap().guard());
    }
    let submit = |request| driver.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel);
    let check = |retry, guard: &rtdb_typed::submit::Guard| {
        let mut request = typed_submit(driver.database_id(), retry, Vec::new());
        request.guards.push(guard.clone());
        request
    };
    submit(typed_submit(driver.database_id(), 2, vec![row(b"b", "fox", 1.0, 1.0)])).await.unwrap();
    for (retry, guard) in (3..).zip(&observations) {
        assert!(matches!(submit(check(retry, guard)).await.unwrap().0.adapter, Some(Evidence::Validated { .. })));
    }
    submit(typed_submit(driver.database_id(), 5, vec![row(b"c", "fox fox", 1.0, 0.0)])).await.unwrap();
    for (retry, guard) in (6..).zip(&observations) {
        assert!(matches!(submit(check(retry, guard)).await.unwrap().0.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    }
}

#[tokio::test]
async fn signed_ranked_answer_guards_replay_valid_slices_and_unindexed_family_members() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, F32, IndexDef, IndexKind, Value},
        query::{Answer, Nearness, Projection, Shape},
        submit::{Evidence, Instant, Mutation, Refusal, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new(Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst))));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = (true).into();
    def.columns.push(ColumnDef { name: "embedding".into(), ty: ColumnType::Vector { dims: 2 }, nullable: false, backfill: None });
    def.indexes = vec![
        IndexDef { name: "words".into(), kind: IndexKind::Text { analyzer: Default::default(), column: "text".into(), filter_fields: Vec::new() } },
        IndexDef { name: "vectors".into(), kind: IndexKind::Vector {
            column: "embedding".into(), filter_fields: Vec::new(), model: None, recall: None, router: Default::default(),
        } },
    ];
    let row = |place: &[u8], from, to, text, components: [f32; 2]| {
        let Mutation::Put { table, mut row } = note_write(b"event", Some(text)) else { unreachable!() };
        row.place = place.to_vec();
        row.valid_from = Some(Instant::At(from));
        row.valid_to = Some(Instant::At(to));
        row.columns.insert("embedding".into(), Term::Value(Value::Vector(components.into_iter().map(F32).collect())));
        Mutation::Put { table, row }
    };
    let place = b"tenant\0a";
    let base = row(place, 10, 40, "fox", [1.0, 0.0]);
    let middle = row(place, 20, 30, "owl", [0.0, 1.0]);
    assert!(matches!(submit_typed!(&writer, epoch, 1, vec![Mutation::Define(def), base]).adapter, Some(Evidence::Applied { .. })));
    assert!(matches!(submit_typed!(&writer, epoch, 2, vec![middle]).adapter, Some(Evidence::Applied { .. })));

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let vector = vec![F32(1.0), F32(0.0)];
    let near = Some(Nearness::Exact);
    let mut guards = Vec::new();
    for shape in [
        Shape::Text { index: "words".into(), query: "fox".into(), project: Projection::All, limit: 1, after: None },
        Shape::Vector { index: "vectors".into(), vector: vector.clone(), near, project: Projection::All, limit: 1, after: None, within: None },
        notes_fusion("words", "vectors", vector, near),
    ] {
        let mut query = notes_query(shape);
        query.predicate.places.clear();
        query.predicate.families.insert(b"tenant".to_vec());
        if let Shape::Fuse { components, .. } = &mut query.shape {
            for component in components { component.predicate = query.predicate.clone(); }
        }
        let (page, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        let after = match &page.answers[0].answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => page.resume.clone().unwrap(),
            Answer::Fused { page, .. } => page.resume.clone().unwrap(),
            _ => panic!("expected a ranked page"),
        };
        assert_eq!(after.position.valid_from, 10);
        match &mut query.shape {
            Shape::Text { after: cursor, .. } | Shape::Vector { after: cursor, .. } | Shape::Fuse { after: cursor, .. } => *cursor = Some(after),
            _ => unreachable!(),
        }
        let (mut page, _) = driver.adapter_read(vec![query.clone()], Some(page.cut.basis.position()), AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        let valid_from = match &page.answers[0].answer {
            Answer::Ranked(page) | Answer::Nearest { page, .. } => page.rows[0].0.0.valid.from,
            Answer::Fused { page, .. } => page.rows[0].0.row.0.valid.from,
            _ => panic!("expected a ranked continuation"),
        };
        assert_eq!(valid_from, 30);
        let answer = page.recorded_answers[0].clone().unwrap();
        guards.push(page.hold_answer(&driver.read_tokens(), &answer).await.unwrap().guard());
    }

    let submit = |request| driver.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted(), &cancel);
    let check = |retry, guard: &rtdb_typed::submit::Guard| {
        let mut request = typed_submit(driver.database_id(), retry, Vec::new());
        request.guards.push(guard.clone());
        request
    };
    submit(typed_submit(driver.database_id(), 3, vec![row(place, 10, 20, "fox", [1.0, 0.0])])).await.unwrap();
    for (retry, guard) in (4..).zip(&guards) {
        assert!(matches!(submit(check(retry, guard)).await.unwrap().0.adapter, Some(Evidence::Validated { .. })));
    }
    submit(typed_submit(driver.database_id(), 7, vec![row(b"tenant\0b", 10, 20, "fox fox", [1.0, 0.0])])).await.unwrap();
    for (retry, guard) in (8..).zip(&guards) {
        assert!(matches!(submit(check(retry, guard)).await.unwrap().0.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    }
}

#[tokio::test]
async fn a_grouped_live_erase_keeps_the_signed_amount_after_takeover() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, IndexDef, IndexKind, Value},
        query::{Answer, Shape},
        submit::{EraseUnits, Evidence, Mutation, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "kept".into(), kind: IndexKind::Total {
        group_by: vec!["text".into()], sums: vec!["amount".into()], keeps_erased: true,
        overflow: Default::default(), on_expire: Default::default(), bound: None,
    } }];
    let declare = Mutation::DefineWithCoverage {
        def, visibility: None, uncovered_fields: ["text".to_owned(), "amount".to_owned()].into(),
    };
    assert!(matches!(submit_typed!(&writer, epoch, 1, vec![declare]).adapter, Some(Evidence::Applied { .. })));
    let Mutation::Put { table, mut row } = note_write(b"erased", Some("group")) else { unreachable!() };
    row.units.insert(b"unit/subject".to_vec());
    row.columns.insert("amount".into(), Term::Value(Value::Int64(-17)));
    clock.store(110, Ordering::SeqCst);
    assert!(matches!(submit_typed!(&writer, epoch, 2, vec![Mutation::Put { table, row }]).adapter, Some(Evidence::Applied { .. })));
    clock.store(120, Ordering::SeqCst);
    let erase = Mutation::Erase(EraseUnits { units: [b"unit/subject".to_vec()].into(), permit: [9; 32], hold: None, requested_at: None });
    cell.pass_writes();
    assert!(matches!(submit_typed!(&writer, epoch, 3, vec![erase]).adapter, Some(Evidence::Applied { .. })));
    writer.flush().await.unwrap();
    drop(writer);
    cell.past_lease();
    let writer = cell.writer(id, 2).await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let query = notes_query(Shape::Total { index: "kept".into(), group: vec![Value::Utf8("group".into())], frame: None });
    let (page, _) = driver.adapter_read(
        vec![query, notes_query(Shape::Count)], None, AdapterReadEvidence::None,
        &ReaderScope::Unrestricted, &CancellationToken::new(), false,
    ).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Total { count: 1, sums: vec![-17] });
    assert_eq!(page.answers[1].answer, Answer::Count(0));
}

#[tokio::test]
async fn a_grouped_expiry_replacement_preserves_its_old_total_after_flush_and_takeover() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        model::{ColumnDef, ColumnType, IndexDef, IndexKind, OnExpire, Value},
        query::{Answer, Shape},
        submit::{Evidence, Instant, Mutation, Term},
    };
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.expires = true;
    def.columns.push(ColumnDef { name: "amount".into(), ty: ColumnType::Int64, nullable: false, backfill: None });
    def.indexes = vec![IndexDef { name: "events".into(), kind: IndexKind::Total {
        group_by: vec!["text".into()], sums: vec!["amount".into()], keeps_erased: false, overflow: Default::default(),
        on_expire: OnExpire::Fold, bound: None,
    } }];
    let declare = Mutation::DefineWithCoverage {
        def, visibility: None, uncovered_fields: ["text".to_owned(), "amount".to_owned()].into(),
    };
    assert!(matches!(submit_typed!(&writer, epoch, 1, vec![declare]).adapter, Some(Evidence::Applied { .. })));
    let event = |group, amount, expires| {
        let Mutation::Put { table, mut row } = note_write(b"event", Some(group)) else { unreachable!() };
        row.units.insert(b"unit/subject".to_vec());
        row.columns.insert("amount".into(), Term::Value(Value::Int64(amount)));
        row.expires = Some(Instant::At(expires));
        Mutation::Put { table, row }
    };
    clock.advance_to(110);
    let before = submit_typed!(&writer, epoch, 2, vec![event("old", -9, 120)]).basis.position();
    clock.advance_to(130);
    let replaced = submit_typed!(&writer, epoch, 3, vec![event("new", 23, 1_000)]);
    assert!(matches!(replaced.adapter, Some(Evidence::Applied { .. })));
    writer.flush().await.unwrap();
    drop(writer);
    cell.past_lease();
    let writer = cell.writer(id, 2).await;
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), Arc::clone(&cell.memory));
    let scope = ReaderScope::Unrestricted;
    let cancel = CancellationToken::new();
    let query = |group: &str| notes_query(Shape::Total { index: "events".into(), group: vec![Value::Utf8(group.into())], frame: None });
    let (page, _) = driver.adapter_read(vec![query("old"), query("new")], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    assert_eq!(page.answers[0].answer, Answer::Total { count: 1, sums: vec![-9] });
    assert_eq!(page.answers[1].answer, Answer::Total { count: 1, sums: vec![23] });
    let (old, _) = driver.adapter_read(vec![query("old")], Some(before), AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
    assert_eq!(old.answers[0].answer, page.answers[0].answer);
}

#[tokio::test]
async fn a_family_resolution_folds_only_the_expired_child_event() {
    use rtdb_typed::{model::{IndexDef, IndexKind, OnExpire}, query::{Answer, Shape}, submit::{EraseUnits, Evidence, Instant, Mutation}};
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let parent_id = Uuid::from_u128(1);
    let child_id = Uuid::from_u128(2);
    cell.create(parent_id).await;
    let parent = cell.writer(parent_id, 1).await;
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    let mut definition = notes_definition();
    let Mutation::Define(def) = &mut definition else { unreachable!() };
    def.expires = true;
    for (name, keeps_erased) in [("events", false), ("kept_events", true)] {
        def.indexes.push(IndexDef { name: name.into(), kind: IndexKind::Total {
            group_by: Vec::new(), sums: Vec::new(), keeps_erased, overflow: Default::default(), on_expire: OnExpire::Fold, bound: None,
        } });
    }
    assert!(matches!(submit_typed!(&parent, parent_epoch, 1, vec![definition]).adapter, Some(Evidence::Applied { .. })));
    let parent = Seat::new(parent);
    let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;

    let child = cell.writer(child_id, 1).await;
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let units = BTreeSet::from([b"unit/subject".to_vec()]);
    let event = |id, expires, units: &BTreeSet<Vec<u8>>| {
        let Mutation::Put { table, mut row } = note_write(id, Some("private")) else { unreachable!() };
        row.units.clone_from(units);
        row.expires = Some(Instant::At(expires));
        Mutation::Put { table, row }
    };
    clock.advance_to(110);
    let rows = vec![event(b"expired", 120, &units), event(b"live", 1_000, &units)];
    assert!(matches!(submit_typed!(&child, child_epoch, 11, rows).adapter, Some(Evidence::Applied { .. })));

    clock.advance_to(130);
    cell.pass_writes();
    let erased = submit_typed!(parent.handle(), parent_epoch, 2, vec![Mutation::Erase(EraseUnits {
        units, permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })));
    cell.past_lease();
    clock.advance_to(140);
    let later = submit_typed!(&child, child_epoch, 12, vec![event(b"other", 1_000, &BTreeSet::new())]);
    assert!(matches!(later.adapter, Some(Evidence::Applied { .. })));

    let child = Seat::new(child);
    child.maintenance().flush().await.unwrap();
    let driver = HostedDatabase::new(Arc::clone(child.handle()), Arc::clone(&cell.memory));
    let queries = ["events", "kept_events"].map(|index| notes_query(Shape::Total {
        index: index.into(), group: Vec::new(), frame: None,
    }));
    let (read, _) = driver.adapter_read(
        queries.into(), Some(later.basis.position()), rtdb_database::feeds::AdapterReadEvidence::None,
        &ReaderScope::Unrestricted, &CancellationToken::new(), false,
    ).await.unwrap();
    assert_eq!(read.answers[0].answer, Answer::Total { count: 2, sums: Vec::new() });
    assert_eq!(read.answers[1].answer, Answer::Total { count: 3, sums: Vec::new() });
}

#[tokio::test]
async fn adapter_changes_order_an_exact_family_erase_at_the_child_resolution() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::submit::{EraseUnits, Evidence, Mutation};
    use rtdb_value::labels::ReaderScope;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let parent_id = Uuid::from_u128(1);
    let child_id = Uuid::from_u128(2);
    cell.create(parent_id).await;
    let parent = cell.writer(parent_id, 1).await;
    let parent_epoch = parent.adapter_writer().await.unwrap().epoch;
    assert!(matches!(submit_typed!(&parent, parent_epoch, 1, vec![notes_definition()]).adapter, Some(Evidence::Applied { .. })));
    let parent = Seat::new(parent);
    let (at, root) = parent.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;

    let child = cell.writer(child_id, 1).await;
    let child_epoch = child.adapter_writer().await.unwrap().epoch;
    let Mutation::Put { table, mut row } = note_write(b"erased", Some("private")) else { unreachable!() };
    row.units.insert(b"unit/subject".to_vec());
    clock.fetch_add(10, Ordering::SeqCst);
    let written = submit_typed!(&child, child_epoch, 11, vec![Mutation::Put { table, row }]);
    assert!(matches!(written.adapter, Some(Evidence::Applied { .. })));

    clock.fetch_add(10, Ordering::SeqCst);
    cell.pass_writes();
    let erased = submit_typed!(parent.handle(), parent_epoch, 2, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/subject".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]);
    assert!(matches!(erased.adapter, Some(Evidence::Applied { .. })));
    cell.past_lease();
    clock.fetch_add(10, Ordering::SeqCst);
    let later = submit_typed!(&child, child_epoch, 12, vec![note_write(b"kept", Some("public"))]);
    assert!(matches!(later.adapter, Some(Evidence::Applied { .. })));

    let child = Seat::new(child);
    let driver = HostedDatabase::new(Arc::clone(child.handle()), Arc::clone(&cell.memory));
    let table = notes().table_ref();
    let key = rtdb_value::place::row_key(b"public", b"erased");
    let end = [key.as_slice(), &[0u8]].concat();
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(AdapterChangesRequest {
        columns: None, table, ranges: vec![(key.clone(), Some(end.clone()))], after: written.basis.position(), after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None,
        through: Some(later.basis.position()), scope: ReaderScope::Unrestricted,
    }, &CancellationToken::new()).await.unwrap() else { panic!("child change page") };

    let [touch] = touches.as_slice() else { panic!("one exact erase: {touches:?}") };
    assert!(written.basis.position() < touch.at && touch.at < later.basis.position());
    assert_eq!(touch.key, key);
    assert_eq!(touch.change, AdapterChange::Erase { end: Some(end) });
    assert!(touch.visible && touch.before.is_empty());
}

#[tokio::test]
async fn named_global_feed_changes_incarnation_when_home_applies_a_restore() {
    use rtdb_value::error::{ConflictKind, Kind};

    let (cell, clock, attachment, seat) = clocked_writer().await;
    let cancel = CancellationToken::new();
    let first = attachment.write().transact(write(1, "kept", None).into(), &cancel).await.unwrap();
    clock.advance_to(20);
    let second = attachment.write().transact(write(2, "undone", None).into(), &cancel).await.unwrap();

    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let keys = BTreeSet::from([b"installed-program".to_vec()]);
    let scope = ReaderScope::Unrestricted;
    let (opened, _) = driver.named_global_changes(&keys, None, &scope).await.unwrap();
    clock.advance_to(30);
    seat.maintenance().restore_to(first.system_time).await.unwrap();

    let refusal = driver.named_global_changes(&keys, Some(opened.cursor), &scope).await.err().unwrap();
    assert_eq!(refusal.kind, Kind::Conflict(ConflictKind::IncarnationChanged));
    let (reopened, _) = driver.named_global_changes(&keys, None, &scope).await.unwrap();
    assert!(reopened.cursor.incarnation.marker > second.basis.version());
    assert!(reopened.cursor.position >= reopened.cursor.incarnation.marker);
}

#[tokio::test]
async fn adapter_changes_page_across_a_flush_and_mark_a_cursor_inside_a_restore() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, MissedRestores};
    use rtdb_typed::changes::FeedEnd;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = notes().table_ref();
    let defined = submit_typed!(&writer, epoch, 9, vec![notes_definition()]);
    clock.advance_by(10);
    let first = submit_typed!(&writer, epoch, 1, vec![note_write(b"k", Some("one"))]);
    let (flushed, _) = writer.retained_root(None).await.unwrap();
    assert!(flushed >= first.basis.position());
    clock.advance_by(10);
    let second = submit_typed!(&writer, epoch, 2, vec![note_write(b"k", Some("two"))]);

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let request = |after, scope: Option<rtdb_value::labels::LabelScope>| AdapterChangesRequest {
        columns: None, table: table.clone(), ranges: vec![], after, through: None, after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None,
        scope: scope.map_or(rtdb_value::labels::ReaderScope::Unrestricted, rtdb_value::labels::ReaderScope::scoped),
    };
    let AdapterChanges::Touches { touches, through, .. } = driver.adapter_changes(request(defined.basis.position(), None), &cancel).await.unwrap() else {
        panic!("no restore lies under the cursor")
    };
    assert_eq!(through, second.basis.position());
    let key = rtdb_value::place::row_key(b"public", b"k");
    let texts = touches.iter().map(|touch| match &touch.change {
        AdapterChange::Put { cells, .. } => (touch.at, touch.key.clone(), cells.get("text").cloned()),
        other => panic!("only puts: {other:?}"),
    }).collect::<Vec<_>>();
    assert_eq!(texts, vec![
        (first.basis.position(), key.clone(), Some(rtdb_value::value::Value::Utf8("one".into()))),
        (second.basis.position(), key.clone(), Some(rtdb_value::value::Value::Utf8("two".into()))),
    ], "the flushed write and the live one, each at its position and under its place and id");
    assert!(touches.iter().all(|touch| touch.visible && !touch.withheld && touch.latest_erasure.is_none()));

    let outside = rtdb_value::labels::LabelScope { read: BTreeSet::from([vec![1]]), ..Default::default() };
    let AdapterChanges::Touches { touches: scoped, .. } = driver.adapter_changes(request(defined.basis.position(), Some(outside)), &cancel).await.unwrap() else {
        panic!("no restore lies under the cursor")
    };
    assert_eq!(scoped.len(), touches.len());
    assert!(scoped.iter().all(|touch| !touch.visible), "a scope that cannot read the unlabelled table sees none of its touches");
    assert_eq!(
        scoped.iter().map(|touch| touch.event_key).collect::<Vec<_>>(),
        touches.iter().map(|touch| touch.event_key).collect::<Vec<_>>(),
    );

    let (read, _) = driver.adapter_read(vec![notes_rows(0, false, None)], None, rtdb_database::feeds::AdapterReadEvidence::Exact, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert!(read.frame_digest.is_some(), "the cut's frame digest is delivered as its evidence");
    let origins = answered_rows(&read).0.iter().map(|(row, origin)| (row.id.clone(), *origin)).collect::<Vec<_>>();
    assert_eq!(origins, vec![(b"k".to_vec(), rtdb_typed::read::AdapterOrigin::Committed { database: None, position: second.basis.position() })],
        "the visible version's own write position");

    seat.maintenance().restore_to(first.system_time).await.unwrap();
    let restored = driver.adapter_changes(request(second.basis.position(), None), &cancel).await.unwrap();
    let AdapterChanges::Restored { past, .. } = restored else { panic!("a cursor in the undone interval reads its marker: {restored:?}") };
    let (cap, at) = (past.cap(), past.at());
    assert!(cap <= second.basis.position() && second.basis.position() < at, "{cap} {at}");

    clock.advance_to(10_000);
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let recent = submit_typed!(seat.handle(), epoch, 3, vec![note_write(b"recent", Some("three"))]);
    assert!(matches!(&recent.adapter, Some(rtdb_typed::submit::Evidence::Applied { .. })), "{:?}", recent.adapter);
    // The state that stood as the window opened is kept, so the floor passes the restore only once this commit stands there.
    clock.advance_to(20_000);
    submit_typed!(seat.handle(), epoch, 4, vec![note_write(b"recent", Some("four"))]);
    seat.maintenance().set_history_window(std::time::Duration::from_micros(5)).await.unwrap();
    seat.maintenance().retained_root(None).await.unwrap();
    let expired = driver.adapter_changes(request(first.basis.position(), None), &cancel).await.unwrap();
    let AdapterChanges::Expired { end: FeedEnd::Retired { floor }, time, restores } = expired else { panic!("a cursor below the floor expires: {expired:?}") };
    assert!(floor > first.basis.position());
    assert!(time.is_none_or(|time| time > first.system_time), "the floor's batch time is above the expired cursor's");
    let resumed = driver.adapter_changes(request(floor, None), &cancel).await.unwrap();
    assert!(!matches!(resumed, AdapterChanges::Expired { .. }), "the feed goes on from its floor: {resumed:?}");
    match restores {
        MissedRestores::Last(restore) => assert_eq!((restore.cap, restore.at), (cap, at), "the restore whose record lies at or below the floor"),
        MissedRestores::Never => assert!(at > floor, "only a restore above the floor is left for the feed to report"),
        MissedRestores::Unread => panic!("the feed reads the history that it refuses from"),
    }
}

/// A restore, a birth and a drop hide rows without writing them, so no version in a window names them. A window never lies
/// over a restore of its own database, and a fork's window over a restore of its parent shows what the fork inherited. The
/// feed of the table finds its rows by the versions in the window and the feed of a place by its addresses, and both agree.
#[tokio::test]
async fn a_feed_tells_the_same_over_rows_that_a_restore_a_birth_or_a_drop_hid() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::submit::Mutation;

    let (cell, clock, _, seat) = clocked_writer().await;
    let (parent, child) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancel = CancellationToken::new();
    let commit = async |retry: u8, ops: Vec<Mutation>| {
        clock.advance_by(10);
        let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
        submit_typed!(seat.handle(), epoch, retry, ops)
    };
    let defined = commit(1, vec![notes_definition()]).await.basis.position();
    let kept = commit(2, vec![note_write(b"changed", Some("one")), note_write(b"still", Some("one"))]).await;
    let cap = kept.basis.position();
    let undone = commit(3, vec![note_write(b"changed", Some("two")), note_write(b"new", Some("two"))]).await.basis.position();
    clock.advance_by(10);
    seat.maintenance().restore_to(kept.system_time).await.unwrap();

    let request = |after, after_event, ranges| AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges, after, through: None, after_event,
        pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    };
    let place = || vec![rtdb_value::place::place_key_range(b"public").unwrap()];
    let page = async |database: &HostedDatabase, after, after_event| {
        let mut pages = Vec::new();
        for ranges in [Vec::new(), place()] {
            let answer = database.adapter_changes(request(after, after_event, ranges), &cancel).await.unwrap();
            let AdapterChanges::Touches { touches, through, .. } = answer else { panic!("({after}, {after_event:?}): {answer:?}") };
            let rows = touches.iter().filter(|touch| touch.change != AdapterChange::Schema)
                .map(|touch| (touch.at, touch.key.clone())).collect::<Vec<_>>();
            pages.push((through, rows));
        }
        let of_place = pages.pop().unwrap();
        assert_eq!(pages, [of_place.clone()], "the table and its only place");
        of_place
    };
    let key = |id: &[u8]| rtdb_value::place::row_key(b"public", id);
    let sorted = |mut page: (u64, Vec<(u64, Vec<u8>)>)| { page.1.sort(); page };

    let own = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    assert_eq!(sorted(page(&own, defined, None).await), (cap, vec![(cap, key(b"changed")), (cap, key(b"still"))]),
        "a page below a restore ends at its cap");
    let mut marker = 0;
    for after in [cap, undone] {
        for ranges in [Vec::new(), place()] {
            let answer = own.adapter_changes(request(after, None, ranges), &cancel).await.unwrap();
            let AdapterChanges::Restored { past, .. } = answer else { panic!("{after} lies in the undone interval: {answer:?}") };
            assert_eq!(past.cap(), cap);
            marker = past.at();
        }
    }
    assert!(page(&own, marker, Some([0; 32])).await.1.is_empty(), "the commit of the restore writes no row");
    let later = commit(4, vec![note_write(b"later", Some("three"))]).await.basis.position();
    assert_eq!(page(&own, marker, Some([0; 32])).await, (later, vec![(later, key(b"later"))]), "nor does a cursor inside it name one");

    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child, parent, at, root).await;
    let beyond = commit(5, vec![note_write(b"still", Some("parent"))]).await.basis.position();
    let fork = HostedDatabase::new(DatabaseHandle::open(Arc::new(cell.writer(child, 1).await)), Arc::clone(&cell.memory));
    let inherited = vec![(cap, key(b"changed")), (cap, key(b"still")), (later, key(b"later"))];
    let (_, rows) = sorted(page(&fork, defined, None).await);
    assert_eq!(rows, inherited, "neither the undone versions nor the parent's later one");

    let dropped = commit(6, vec![Mutation::DropTable { table: notes(), permit: [7; 32] }]).await.basis.position();
    let again = commit(7, vec![notes_definition(), note_write(b"again", Some("four"))]).await.basis.position();
    for ranges in [Vec::new(), place()] {
        let AdapterChanges::Touches { touches, .. } = own.adapter_changes(request(beyond, None, ranges), &cancel).await.unwrap()
            else { panic!("no restore lies after the drop") };
        let told = touches.iter().map(|touch| (touch.at, touch.change == AdapterChange::Schema)).collect::<Vec<_>>();
        assert_eq!(told, [(dropped, true), (again, true), (again, false)], "the drop is told as one event, and no row of it");
        assert!(touches.last().unwrap().before.is_empty());
    }
}

/// A reader at the cap of a restore holds a row that an erase removed. The restore undid the batch of the erase and not the
/// erase, and the feed resumes after the marker, so the reader is told to rebuild. The answer names the restore.
#[tokio::test]
async fn adapter_changes_give_no_marker_over_an_erase_the_reader_may_hold() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, MissedRestores};
    use rtdb_typed::submit::Mutation;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 9, vec![notes_definition()]);
    clock.advance_by(10);
    let mut row = note_write(b"gone", Some("private"));
    let Mutation::Put { row: held, .. } = &mut row else { unreachable!() };
    let units = BTreeSet::from([b"unit/gone".to_vec()]);
    held.units.clone_from(&units);
    let first = submit_typed!(&writer, epoch, 1, vec![row]);
    clock.advance_by(10);
    let erase = Mutation::Erase(rtdb_typed::submit::EraseUnits { units, permit: [7; 32], hold: None, requested_at: None });
    cell.pass_writes();
    let erased = submit_typed!(&writer, epoch, 2, vec![erase]);

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let request = |after, ranges| AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges, after, through: None, after_event: None,
        pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    };
    let place = |place: &[u8]| vec![rtdb_value::place::place_key_range(place).unwrap()];
    let cap = first.basis.position();
    let mut markers = Vec::new();
    for _ in 0..2 {
        clock.advance_by(10);
        seat.maintenance().restore_to(first.system_time).await.unwrap();
        for ranges in [Vec::new(), place(b"public")] {
            let answer = driver.adapter_changes(request(cap, ranges.clone()), &cancel).await.unwrap();
            let AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Cut { head: floor }, restores: MissedRestores::Last(restore), .. } = answer else {
                panic!("the reader never hears of the erase again: {answer:?}")
            };
            assert_eq!(restore.cap, cap);
            assert!(erased.basis.position() < restore.at && restore.at <= floor);
            let resumed = driver.adapter_changes(request(floor, ranges), &cancel).await.unwrap();
            assert!(matches!(resumed, AdapterChanges::Touches { .. }), "the feed goes on from that head: {resumed:?}");
            markers.push(restore.at);
        }
        let marker = *markers.last().unwrap();
        let AdapterChanges::Restored { past, .. } = driver.adapter_changes(request(cap, place(b"other")), &cancel).await.unwrap() else {
            panic!("no erase touched the other place")
        };
        assert_eq!((past.cap(), past.at()), (cap, marker));
        let AdapterChanges::Restored { past, .. } =
            driver.adapter_changes(request(erased.basis.position(), Vec::new()), &cancel).await.unwrap()
        else { panic!("a cursor inside the interval rebuilds from the cap") };
        assert_eq!((past.cap(), past.at()), (cap, marker));
        assert!(matches!(driver.adapter_changes(request(marker, Vec::new()), &cancel).await.unwrap(), AdapterChanges::Touches { .. }));
    }
    assert!(markers[0] == markers[1] && markers[1] < markers[2], "the newest restore is the one named: {markers:?}");
}

/// No event of an instant series tells of an erased sample. The feed of its table ends at the erase, also over a restore that
/// undid the batch of the erase. The mark names no place, so the feed of another place ends as well. A read taken at the erase
/// goes on.
#[tokio::test]
async fn a_series_feed_ends_at_an_erased_sample() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType}, submit::Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    submit_typed!(&writer, epoch, 9, vec![Mutation::Define(def)]);
    clock.advance_by(10);
    let units = BTreeSet::from([b"unit/gone".to_vec()]);
    let put = Mutation::InstantSeries(Edit {
        table: notes(), place: b"public".to_vec(), series_id: b"tick".to_vec(), key_payload: b"tick".to_vec(),
        label: b"public".to_vec(), op: Op::Put(Sample {
            at_micros: 10, value: vec![1], label: b"public".to_vec(), units: units.clone(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    });
    let first = submit_typed!(&writer, epoch, 1, vec![put]);
    clock.advance_by(10);
    let erase = Mutation::Erase(rtdb_typed::submit::EraseUnits { units, permit: [7; 32], hold: None, requested_at: None });
    cell.pass_writes();
    let erased = submit_typed!(&writer, epoch, 2, vec![erase]);

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let request = |after, ranges| AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges, after, through: None, after_event: None,
        pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    };
    let place = |place: &[u8]| vec![rtdb_value::place::place_key_range(place).unwrap()];
    let cap = first.basis.position();
    for ranges in [Vec::new(), place(b"public"), place(b"other")] {
        let answer = driver.adapter_changes(request(cap, ranges), &cancel).await.unwrap();
        assert!(matches!(answer, AdapterChanges::Expired { .. }), "{answer:?}");
    }
    for ranges in [Vec::new(), place(b"public"), place(b"other")] {
        let answer = driver.adapter_changes(request(erased.basis.position(), ranges), &cancel).await.unwrap();
        assert!(matches!(answer, AdapterChanges::Touches { .. }), "{answer:?}");
    }
    clock.advance_by(10);
    seat.maintenance().restore_to(first.system_time).await.unwrap();
    let answer = driver.adapter_changes(request(cap, Vec::new()), &cancel).await.unwrap();
    assert!(matches!(answer, AdapterChanges::Expired { .. }), "{answer:?}");
    let answer = driver.adapter_changes(request(cap, place(b"other")), &cancel).await.unwrap();
    assert!(matches!(answer, AdapterChanges::Expired { .. }), "{answer:?}");
}

/// A reader stands exactly at the cap of a restore. Without an erase in the undone interval it goes on after the marker and no
/// feed expires. An erase of a sample after the restore is none of the interval: the reader gets the marker all the same, and its
/// feed ends at the erase.
#[tokio::test]
async fn a_series_reader_at_the_cap_passes_a_restore_before_an_erase() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{changes::FeedEnd, instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType}, submit::Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    submit_typed!(&writer, epoch, 9, vec![Mutation::Define(def)]);
    let put = |series: &[u8]| Mutation::InstantSeries(Edit {
        table: notes(), place: b"public".to_vec(), series_id: series.to_vec(), key_payload: series.to_vec(),
        label: b"public".to_vec(), op: Op::Put(Sample {
            at_micros: 10, value: vec![1], label: b"public".to_vec(), units: [b"unit/gone".to_vec()].into(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    });
    clock.advance_by(10);
    let first = submit_typed!(&writer, epoch, 1, vec![put(b"a")]);
    clock.advance_by(10);
    submit_typed!(&writer, epoch, 2, vec![put(b"b")]);

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let page = async |after| driver.adapter_changes(AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges: Vec::new(), after, through: None, after_event: None, holds_nothing_at: None,
        pinned_rows: Default::default(), scan_events: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    }, &cancel).await.unwrap();
    clock.advance_by(10);
    seat.maintenance().restore_to(first.system_time).await.unwrap();
    let cap = first.basis.position();
    let AdapterChanges::Restored { past, .. } = page(cap).await else { panic!("nothing in the interval was erased") };
    assert_eq!(past.cap(), cap);
    assert!(matches!(page(past.at()).await, AdapterChanges::Touches { .. }), "the feed goes on without a rebuild");

    clock.advance_by(10);
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let erase = Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: [b"unit/gone".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
    });
    let erased = submit_typed!(seat.handle(), epoch, 3, vec![erase]).basis.position();
    let AdapterChanges::Restored { past: again, .. } = page(cap).await else { panic!("the erase came after the restore") };
    assert_eq!((again.cap(), again.at()), (cap, past.at()));
    let ended = page(past.at()).await;
    assert!(matches!(ended, AdapterChanges::Expired { end: FeedEnd::Cut { head }, .. } if head == erased), "{ended:?}");
}

/// A page that ends below the newest erase ends at an older one in its window, and a page between the two goes on. (Unrun.)
#[tokio::test]
async fn a_series_page_below_the_newest_erase_ends_at_an_older_one() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType}, submit::Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    submit_typed!(&writer, epoch, 9, vec![Mutation::Define(def)]);
    let put = |series: &[u8], unit: &[u8]| Mutation::InstantSeries(Edit {
        table: notes(), place: b"public".to_vec(), series_id: series.to_vec(), key_payload: series.to_vec(),
        label: b"public".to_vec(), op: Op::Put(Sample {
            at_micros: 10, value: vec![1], label: b"public".to_vec(), units: [unit.to_vec()].into(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    });
    let erase = |unit: &[u8]| Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: [unit.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
    });
    cell.pass_writes();
    let mut at = Vec::new();
    for (request, edits) in [
        (1, vec![put(b"a", b"unit/a"), put(b"b", b"unit/b")]), (2, vec![erase(b"unit/a")]), (3, vec![put(b"c", b"unit/c")]),
        (4, vec![erase(b"unit/b")]),
    ] {
        clock.advance_by(10);
        at.push(submit_typed!(&writer, epoch, request, edits).basis.position());
    }

    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    for (after, through, ends) in [(at[0], at[1], true), (at[0], at[2], true), (at[1], at[2], false), (at[1], at[3], true)] {
        let answer = driver.adapter_changes(AdapterChangesRequest {
            columns: None, table: notes().table_ref(), ranges: Vec::new(), after, through: Some(through), after_event: None,
            pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None,
            scope: rtdb_value::labels::ReaderScope::Unrestricted,
        }, &cancel).await.unwrap();
        assert_eq!(matches!(answer, AdapterChanges::Expired { .. }), ends, "{after} to {through}: {answer:?}");
    }
}

/// A reader who held nothing at its opening lists every kept version of a sample past an erase of another one.
#[tokio::test]
async fn a_series_feed_opened_empty_passes_the_erases_before_its_opening() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType}, submit::Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    let defined = submit_typed!(&writer, epoch, 9, vec![Mutation::Define(def)]).basis.position();
    let put = |series: &[u8], value: u8, units: &[&[u8]]| Mutation::InstantSeries(Edit {
        table: notes(), place: b"public".to_vec(), series_id: series.to_vec(), key_payload: series.to_vec(),
        label: b"public".to_vec(), op: Op::Put(Sample {
            at_micros: 10, value: vec![value], label: b"public".to_vec(), units: units.iter().map(|unit| unit.to_vec()).collect(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    });
    let erase = |unit: &[u8]| Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: [unit.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
    });
    clock.advance_by(10);
    let first = submit_typed!(&writer, epoch, 1, vec![put(b"a", 1, &[b"unit/held"])]);
    clock.advance_by(10);
    submit_typed!(&writer, epoch, 2, vec![put(b"a", 2, &[])]);
    clock.advance_by(10);
    let before_erase = submit_typed!(&writer, epoch, 3, vec![put(b"b", 3, &[b"unit/gone"])]).basis.position();
    clock.advance_by(10);
    let opened = submit_typed!(&writer, epoch, 4, vec![erase(b"unit/gone")]).basis.position();

    let seat = Seat::new(writer);
    let writer = seat.handle();
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let page = async |after, holds_nothing_at| driver.adapter_changes(AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges: Vec::new(), after, through: None, after_event: None, holds_nothing_at,
        pinned_rows: Default::default(), scan_events: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    }, &cancel).await;
    for held in [None, Some(before_erase)] {
        let answer = page(defined, held).await.unwrap();
        assert!(matches!(answer, AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Cut { head }, .. } if head == opened), "{answer:?}");
    }
    let answer = page(defined, Some(opened)).await.unwrap();
    let AdapterChanges::Touches { touches, .. } = answer else { panic!("the feed opened past the erase: {answer:?}") };
    let samples = touches.iter().filter_map(|touch| match &touch.change {
        AdapterChange::InstantSeries(Edit { series_id, op: Op::Put(sample), .. }) => Some((series_id.clone(), sample.value[0], sample.units.clone())),
        _ => None,
    }).collect::<Vec<_>>();
    assert_eq!(samples, [(b"a".to_vec(), 1, [b"unit/held".to_vec()].into()), (b"a".to_vec(), 2, BTreeSet::new())]);
    let nameless = touches.iter().filter(|touch| touch.change == AdapterChange::ErasedSample).collect::<Vec<_>>();
    assert!(matches!(nameless[..], [touch] if touch.key.is_empty()), "{touches:?}");
    assert!(page(defined, Some(opened + 1)).await.is_err(), "a page of an older head than the opening is refused");

    clock.advance_by(10);
    let later = submit_typed!(writer, epoch, 5, vec![erase(b"unit/held")]).basis.position();
    assert!(matches!(page(defined, Some(opened)).await.unwrap(),
        AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Cut { head }, .. } if head == later), "an erase after the opening ends the feed");
    assert!(matches!(page(defined, Some(later)).await.unwrap(), AdapterChanges::Touches { .. }), "a new feed opens past it");

    // The restore undoes the commits of the erases and not the erases.
    clock.advance_by(10);
    seat.maintenance().restore_to(first.system_time).await.unwrap();
    let cap = first.basis.position();
    assert!(matches!(page(cap, Some(opened)).await.unwrap(), AdapterChanges::Expired { .. }));
    assert!(matches!(page(cap, Some(later)).await.unwrap(), AdapterChanges::Restored { .. }));
}

/// The first version of a row is replaced, the replacement is erased, and a merge drops the first version before the feed reaches
/// the erase. The reader of the first version learns at the replacement that it ended. The erase cannot tell: it passes a feed that
/// opened empty after it, and it names only the label of the replacement.
#[tokio::test]
async fn a_label_reader_learns_that_a_row_ended_where_an_erased_put_replaced_it() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{model::{ColumnDef, ColumnType, Value as TypedValue}, submit::{EraseUnits, Mutation, Term}};
    use rtdb_value::labels::{LabelScope, Visibility};

    let scoped = |label: u8| ReaderScope::scoped(LabelScope { read: BTreeSet::from([vec![label]]), write: BTreeSet::new() });
    // The label of the replacement, the reader, whether the feed says that it opened empty, and whether the reader could read
    // the first version, which has label 7.
    for (replacement, reader, empty, reads) in [(7, 7, true, true), (8, 7, true, true), (8, 7, false, true), (7, 9, true, false), (8, 8, true, false)] {
        let (cell, clock) = HostedClock::new(100);
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = cell.writer(id, 1).await;
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
        def.columns.push(ColumnDef { name: "label".into(), ty: ColumnType::Binary, nullable: false, backfill: None });
        let put = |key: &[u8], text: &str, label: u8, units: &[&[u8]]| {
            let mut mutation = note_write(key, Some(text));
            let Mutation::Put { row, .. } = &mut mutation else { unreachable!() };
            row.columns.insert("label".to_owned(), Term::Value(TypedValue::Binary(vec![label])));
            row.units = units.iter().map(|unit| unit.to_vec()).collect();
            mutation
        };
        let start = submit_typed!(&writer, epoch, 0, vec![
            Mutation::DefineGoverned { def, visibility: Visibility { column: "label".into() } },
        ]).basis.position();
        clock.advance_by(10);
        let first = submit_typed!(&writer, epoch, 1, vec![put(b"a", "first", 7, &[])]).basis.position();
        writer.retained_root(None).await.unwrap();
        clock.advance_by(10);
        let replaced = submit_typed!(&writer, epoch, 2, vec![put(b"a", "second", replacement, &[b"unit/gone"])]).basis.position();
        writer.retained_root(None).await.unwrap();
        clock.advance_by(10);
        let floor = submit_typed!(&writer, epoch, 3, vec![put(b"other", "other", 1, &[])]);
        let between = floor.basis.position();
        writer.retained_root(None).await.unwrap();
        clock.advance_by(10);
        cell.pass_writes();
        let erased = submit_typed!(&writer, epoch, 4, vec![Mutation::Erase(EraseUnits {
            units: [b"unit/gone".to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
        })]).basis.position();
        assert!(first < replaced && replaced < between && between < erased);

        let seat = Seat::new(writer);
        let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let page = async |after, through| driver.adapter_changes(AdapterChangesRequest {
            columns: None, table: notes().table_ref(), ranges: Vec::new(), after, through: Some(through), after_event: None,
            pinned_rows: Default::default(), scan_events: None, holds_nothing_at: empty.then_some(erased), scope: scoped(reader),
        }, &cancel).await.unwrap();
        // What the page builder delivers to this reader.
        let told = |answer| {
            let AdapterChanges::Touches { touches, .. } = answer else { panic!("the feed goes on: {answer:?}") };
            touches.into_iter().filter(|touch| touch.visible || !touch.before.is_empty()).collect::<Vec<_>>()
        };
        let opening = told(page(start, first).await);
        assert_eq!(opening.len(), usize::from(reads));
        assert!(opening.iter().all(|touch| matches!(touch.change, AdapterChange::Put { .. })));

        let ending = told(page(first, between).await);
        assert_eq!(ending.len(), usize::from(reads), "{ending:?}");
        for touch in &ending {
            assert_eq!((touch.at, &touch.change), (replaced, &AdapterChange::Delete));
            assert!(matches!(touch.before.as_slice(), [(_, cells)] if cells.get("text") == Some(&Value::Utf8("first".into()))));
            assert!(touch.admission.is_none() && touch.transition_cut.is_none() && !touch.origin.masked());
        }

        // The floor passes the replacement, and the merge drops the version that it ended.
        clock.advance_by(10);
        assert_eq!(seat.handle().raise_floor(between).await.unwrap().raised_to, between);
        seat.maintenance().retained_root(None).await.unwrap();
        rewrite_erasures(&cell, id, &seat).await;
        let table = notes().table_ref();
        let head = seat.maintenance().applied_head().await.unwrap().make_resident(std::slice::from_ref(&table)).await.unwrap();
        assert_eq!(head.catalog().pruned_through(&table), Some(floor.system_time), "the merge read every file of the table");
        // The erase names only the label of the replacement, so the feed that does not say that it opened empty passes it as well.
        assert!(told(page(between, erased).await).is_empty(), "nothing is left that could tell the reader at the erase");
    }
}

/// An edit over an erased sample is told without its series. A removal keeps its own while the history holds what it removed.
#[tokio::test]
async fn a_series_feed_names_no_series_of_an_erased_sample() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{instant::{Edit, Op, Sample}, model::{ColumnDef, ColumnType}, submit::Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    let defined = submit_typed!(&writer, epoch, 9, vec![Mutation::Define(def)]).basis.position();
    let edit = |series: &[u8], op| Mutation::InstantSeries(Edit {
        table: notes(), place: b"public".to_vec(), series_id: series.to_vec(), key_payload: series.to_vec(),
        label: b"public".to_vec(), op,
    });
    let put = |series: &[u8], unit: &[u8]| edit(series, Op::Put(Sample {
        at_micros: 10, value: vec![1], label: b"public".to_vec(), units: [unit.to_vec()].into(),
        expires_micros: None, accepted_micros: None, expires_after_micros: None,
    }));
    let erase = |unit: &[u8]| Mutation::Erase(rtdb_typed::submit::EraseUnits {
        units: [unit.to_vec()].into(), permit: [7; 32], hold: None, requested_at: None,
    });
    clock.advance_by(10);
    submit_typed!(&writer, epoch, 1, vec![put(b"both", b"unit/first"), put(b"removed", b"unit/first")]);
    clock.advance_by(10);
    let written = submit_typed!(&writer, epoch, 2, vec![put(b"both", b"unit/gone"), put(b"alone", b"unit/gone"),
        edit(b"removed", Op::Point(10)), edit(b"vacant", Op::Point(10))]).basis.position();
    let seat = Seat::new(writer);
    let writer = seat.handle();
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    let told = async |after, after_event| {
        let answer = driver.adapter_changes(AdapterChangesRequest {
            columns: None, table: notes().table_ref(), ranges: Vec::new(), after, through: Some(written), after_event,
            pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
        }, &cancel).await.unwrap();
        let AdapterChanges::Touches { touches, .. } = answer else { panic!("the page ends before the erase: {answer:?}") };
        let named = touches.iter().filter_map(|touch| match &touch.change {
            AdapterChange::InstantSeries(edit) => Some((edit.series_id.clone(), matches!(edit.op, Op::Put(_)))),
            _ => None,
        }).collect::<BTreeSet<_>>();
        let erased = touches.iter().filter(|touch| touch.change == AdapterChange::ErasedSample).count();
        (named, erased, touches.iter().map(|touch| (touch.at, touch.event_key)).collect::<Vec<_>>())
    };
    let (_, erased, before) = told(defined, None).await;
    assert_eq!((erased, before.len()), (0, 6));
    let (_, inside) = before[3];
    clock.advance_by(10);
    cell.pass_writes();
    submit_typed!(writer, epoch, 3, vec![erase(b"unit/gone")]);
    // The table lost a sample since, so the vacant removal is told as the erased put is.
    let (named, erased, after) = told(defined, None).await;
    assert_eq!(after, before, "an erase moves no event, and each keeps its receipt");
    assert_eq!((named, erased), ([(b"both".to_vec(), true), (b"removed".to_vec(), true), (b"removed".to_vec(), false)].into(), 3));
    assert_eq!(told(written, Some(inside)).await.2, before[3..], "a cursor inside the commit goes on over the erase");
    // An erased edit names no place, so a reader of one place is told of it too, and a reader of labels ends.
    let part = async |scope, ranges| driver.adapter_changes(AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges, after: defined, through: Some(written), after_event: None,
        pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope,
    }, &cancel).await.unwrap();
    let other = vec![rtdb_value::place::place_key_range(b"other").unwrap()];
    let AdapterChanges::Touches { touches, .. } = part(rtdb_value::labels::ReaderScope::Unrestricted, other).await
        else { panic!("the page ends before the erase") };
    assert!(!touches.is_empty() && touches.iter().all(|touch| touch.key.is_empty() && touch.change == AdapterChange::ErasedSample));

    clock.advance_by(10);
    submit_typed!(writer, epoch, 4, vec![erase(b"unit/first")]);
    let (named, erased, _) = told(defined, None).await;
    assert_eq!((named, erased), (BTreeSet::new(), 6), "what they replaced and removed is erased too");
}

#[tokio::test]
async fn adapter_changes_refuse_below_the_pinned_floor() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, read_adapter_changes_from_floor};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(2);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = notes().table_ref();
    submit_typed!(&writer, epoch, 9, vec![notes_definition()]);
    clock.store(110, Ordering::SeqCst);
    let put = submit_typed!(&writer, epoch, 1, vec![note_write(b"gone", Some("old"))]).basis.position();
    clock.store(120, Ordering::SeqCst);
    let deleted = submit_typed!(&writer, epoch, 2, vec![note_write(b"gone", None)]).basis.position();
    clock.store(130, Ordering::SeqCst);
    let kept_put = submit_typed!(&writer, epoch, 3, vec![note_write(b"kept", Some("live"))]).basis.position();

    let handle = DatabaseHandle::open(std::sync::Arc::new(writer));
    let head = handle.applied_head().await.unwrap().unmasked();
    let files = handle.files();
    let request = |after, through| AdapterChangesRequest {
        columns: None, table: table.clone(), ranges: Vec::new(), after, through, after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: rtdb_value::labels::ReaderScope::Unrestricted,
    };
    let AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Retired { floor }, .. } =
        read_adapter_changes_from_floor(&head, &files, &request(0, None), deleted).await.unwrap()
    else {
        panic!("cursor zero below a positive pinned floor must expire");
    };
    assert_eq!(floor, deleted);
    let AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Retired { floor }, .. } =
        read_adapter_changes_from_floor(&head, &files, &request(put, None), deleted).await.unwrap()
    else {
        panic!("cursor strictly below the pinned floor must expire");
    };
    assert_eq!(floor, deleted);

    let AdapterChanges::Touches { touches, .. } =
        read_adapter_changes_from_floor(&head, &files, &request(deleted, Some(kept_put)), deleted).await.unwrap()
    else {
        panic!("a cursor at the pinned floor pages");
    };
    assert_eq!(
        touches.iter().map(|touch| (touch.at, touch.key.clone(), matches!(touch.change, AdapterChange::Put { .. }))).collect::<Vec<_>>(),
        vec![(kept_put, rtdb_value::place::row_key(b"public", b"kept"), true)],
    );

    let AdapterChanges::Touches { touches, .. } =
        read_adapter_changes_from_floor(&head, &files, &request(put, Some(deleted)), 0).await.unwrap()
    else {
        panic!("receipt for the deletion");
    };
    let resume = AdapterChangesRequest { after_event: Some(touches[0].event_key), ..request(deleted, Some(deleted)) };
    let AdapterChanges::Touches { touches, .. } = read_adapter_changes_from_floor(&head, &files, &resume, deleted).await.unwrap()
        else { panic!("partial cursor at the pinned floor") };
    assert_eq!(touches.len(), 1);
    assert_eq!(touches[0].at, deleted);
    assert_eq!(touches[0].change, AdapterChange::Delete);
}

/// A fork opens at its parent's time floor and records no position floor of its own. Its feed from position 0 expires when
/// that floor passed a version, and is served whole when it passed none.
#[tokio::test]
async fn a_forks_feed_from_position_0_expires_below_the_time_floor_it_inherits() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, read_adapter_changes};
    use rtdb_value::labels::ReaderScope;

    for pruned in [false, true] {
        let (cell, clock, _, seat) = clocked_writer().await;
        let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
        let cancellation = CancellationToken::new();
        if pruned { seat.maintenance().set_history_window(std::time::Duration::from_micros(5)).await.unwrap(); }
        let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
        submit_typed!(seat.handle(), epoch, 9, vec![notes_definition()]);
        let mut written = Vec::new();
        for (key, at) in [(1, 20), (2, 30), (3, 60)] {
            clock.advance_to(at);
            written.push(submit_typed!(seat.handle(), epoch, key, vec![note_write(b"k", Some("edited"))]).basis.position());
        }
        let request = AdapterChangesRequest {
            columns: None, table: notes().table_ref(), ranges: Vec::new(), after: 0, after_event: None,
            pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, through: None, scope: ReaderScope::Unrestricted,
        };
        let served = |changes: AdapterChanges| match changes {
            AdapterChanges::Touches { touches, .. } => touches.iter()
                .filter(|touch| touch.change != AdapterChange::Schema).map(|touch| touch.at).collect::<Vec<_>>(),
            other => panic!("every version is retained: {other:?}"),
        };
        let own = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
        assert_eq!(served(own.adapter_changes(request.clone(), &cancellation).await.unwrap()), written, "no root moved the floor");

        let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
        fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
        let child = DatabaseHandle::open(Arc::new(cell.writer(child_id, 1).await));
        let feed = HostedDatabase::new(child, Arc::clone(&cell.memory));
        let answer = feed.adapter_changes(request.clone(), &cancellation).await.unwrap();
        if pruned {
            let AdapterChanges::Expired { end: rtdb_typed::changes::FeedEnd::Retired { floor }, .. } = answer else { panic!("the floor passed the first two edits: {answer:?}") };
            assert_eq!(floor, written[2]);
            continue;
        }
        assert_eq!(served(answer), written, "the inherited floor passed no version");
        // The parent has a root and a time floor above position 0, and lost nothing either.
        let head = seat.handle().applied_head().await.unwrap().unmasked();
        assert!(head.history_floor() > Timestamp::MIN);
        assert_eq!(served(read_adapter_changes(&head, &seat.handle().files(), &request).await.unwrap()), written);
    }
}

#[tokio::test]
async fn adapter_changes_history_skips_the_consumed_writer_prefix_but_keeps_the_boundary_receipt() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, read_adapter_changes};
    use rtdb_value::labels::ReaderScope;

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let id = Uuid::from_u128(2);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let declared = submit_typed!(&writer, epoch, 9, vec![notes_definition()]).basis.position();
    let written = submit_typed!(&writer, epoch, 1, vec![
        note_write(b"c", Some("first")), note_write(b"a", Some("second")), note_write(b"b", Some("third")),
    ]).basis.position();
    let handle = DatabaseHandle::open(Arc::new(writer));
    let head = handle.applied_head().await.unwrap().unmasked();
    let files = handle.files();
    let request = AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges: Vec::new(), after: declared, after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None,
        through: Some(written), scope: ReaderScope::Unrestricted,
    };
    let AdapterChanges::Touches { touches, .. } = read_adapter_changes(&head, &files, &request).await.unwrap()
        else { panic!("the commit is retained"); };
    assert_eq!(touches.len(), 3);
    let resumed = AdapterChangesRequest { after: written, after_event: Some(touches[1].event_key), ..request };
    let AdapterChanges::Touches { touches: suffix, .. } = read_adapter_changes(&head, &files, &resumed).await.unwrap()
        else { panic!("the partial commit is retained"); };
    assert_eq!(suffix, touches[1..]);
}

#[tokio::test]
async fn a_native_change_page_shows_the_backfills_that_a_read_at_its_end_shows() {
    use rtdb_typed::submit::Mutation;

    let (cell, clock, _, seat) = clocked_writer().await;
    let database = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let commit = async |retry: u8, ops: Vec<Mutation>| {
        clock.advance_by(10);
        submit_typed!(seat.handle(), epoch, retry, ops).basis
    };
    let with_late = |value| Mutation::Define(notes_with_late(value));
    commit(1, vec![notes_definition()]).await;
    let put = commit(2, vec![note_write(b"a", Some("first"))]).await;
    commit(3, vec![with_late(7)]).await;
    commit(4, vec![note_write(b"a", None)]).await;
    commit(5, vec![Mutation::DropTable { table: notes(), permit: [7; 32] }]).await;
    commit(6, vec![notes_definition()]).await;
    commit(7, vec![note_write(b"b", Some("second"))]).await;
    commit(8, vec![with_late(8)]).await;

    let cancellation = CancellationToken::new();
    let images = async |order, until| {
        let page = database.changes(Changes {
            tables: BTreeSet::from([notes().table_ref()]), after: None, until, order,
            images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
        }, &cancellation).await.unwrap();
        page.groups.iter().flat_map(|group| &group.rows).flat_map(|row| row.before.iter().chain(&row.after))
            .map(|image| (image["text"].clone(), image.get("late").cloned())).collect::<Vec<_>>()
    };
    let shown = |text: &str, late: Option<i64>| (Value::Utf8(text.into()), late.map(Value::I64));
    assert_eq!(images(ChangeOrder::Ascending, Some(put)).await, [shown("first", None)], "the page ends before the definition");
    assert_eq!(images(ChangeOrder::Ascending, None).await, [shown("first", Some(7)), shown("first", Some(7))], "it ends before the drop");
    assert_eq!(images(ChangeOrder::Descending, None).await, [shown("second", Some(8)), shown("first", Some(7)), shown("first", Some(7))]);
}

/// The definition of `notes` with a required column `late` that has the backfill `value`.
fn notes_with_late(value: i64) -> rtdb_typed::model::TableDef {
    use rtdb_typed::{model::{ColumnDef, ColumnType, Value as Typed}, submit::Mutation};
    let Mutation::Define(mut wider) = notes_definition() else { unreachable!() };
    wider.columns.push(ColumnDef { name: "late".into(), ty: ColumnType::Int64, nullable: false, backfill: Some(Typed::Int64(value)) });
    wider
}

#[tokio::test]
async fn a_labelled_change_page_shows_the_backfill_of_a_definition_that_it_passed() {
    use rtdb_typed::submit::Mutation;
    use rtdb_value::labels::{LabelScope, Visibility};

    let (_cell, clock, attachment, seat) = clocked_writer().await;
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let commit = async |retry: u8, ops: Vec<Mutation>| {
        clock.advance_by(10);
        submit_typed!(seat.handle(), epoch, retry, ops);
    };
    let governed = |def| Mutation::DefineGoverned { def, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } };
    let Mutation::Define(first) = notes_definition() else { unreachable!() };
    commit(1, vec![governed(first)]).await;
    commit(2, vec![note_write(b"a", Some("first"))]).await;

    let cancel = CancellationToken::new();
    let late = async |label: &[u8]| {
        let labels = LabelScope { read: BTreeSet::from([label.to_vec()]), write: BTreeSet::from([label.to_vec()]) };
        let scope = ServingScope { labels, receipt_namespace: [7; 32], hold: None };
        let request = Changes {
            tables: BTreeSet::from([notes().table_ref()]), after: None, until: None, order: ChangeOrder::Ascending,
            images: ChangeImages::Both, limit: 64, wait: Duration::ZERO,
        };
        let page = attachment.feed().changes_scoped(request, &scope, &cancel).await.unwrap().page;
        page.groups.iter().flat_map(|group| &group.rows).flat_map(|row| row.before.iter().chain(&row.after))
            .map(|image| image.get("late").cloned()).collect::<Vec<_>>()
    };
    assert_eq!(late(b"public").await, [None]);
    commit(3, vec![governed(notes_with_late(7))]).await;
    assert_eq!(late(b"public").await, [Some(Value::I64(7))]);
    commit(4, vec![note_write(b"a", None)]).await;
    assert_eq!(late(b"public").await, [Some(Value::I64(7)), Some(Value::I64(7))]);
    assert_eq!(late(b"other").await, []);
}

#[tokio::test]
async fn a_fork_and_a_restore_show_the_backfills_of_their_own_definitions() {
    use rtdb_typed::submit::Mutation;

    let (cell, clock, parent, seat) = clocked_writer().await;
    let (parent_id, child_id) = (Uuid::from_u128(1), Uuid::from_u128(2));
    let cancellation = CancellationToken::new();
    let values = async |served: &Attachment, basis, sql: &str| {
        let read = served.query().admit(ReadSelector::exact(basis), Timestamp(1_000), &cancellation).await.unwrap();
        sql_values(read, &cell, sql).await
    };
    let late = "SELECT late FROM app.notes";
    let columns = "SELECT COUNT(*) FROM information_schema.columns WHERE table_name = 'notes' AND column_name = 'late'";
    let integers = |values: &[i64]| values.iter().copied().map(Value::I64).collect::<Vec<_>>();
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    submit_typed!(seat.handle(), epoch, 1, vec![notes_definition()]);
    clock.advance_to(20);
    let put = submit_typed!(seat.handle(), epoch, 2, vec![note_write(b"a", Some("first"))]);
    clock.advance_to(30);
    let defined = submit_typed!(seat.handle(), epoch, 3, vec![Mutation::Define(notes_with_late(7))]).basis;
    assert_eq!(values(&parent, defined, late).await, integers(&[7]));

    let (at, root) = seat.maintenance().retained_root(None).await.unwrap();
    fixtures::lineage::bear_head_fork(&cell, child_id, parent_id, at, root).await;
    let writer = Arc::new(cell.writer(child_id, 1).await);
    let child = Attachment::new(HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory)));
    let inherited = child.placed().handle().applied_head().await.unwrap().cut().basis;
    assert_eq!(values(&child, inherited, late).await, integers(&[7]), "the definition is inherited");
    let child_epoch = writer.adapter_writer().await.unwrap().epoch;
    clock.advance_to(40);
    let mut wider = notes_with_late(7);
    wider.columns.push(rtdb_typed::model::ColumnDef { name: "more".into(), ..wider.columns[1].clone() });
    let widened = submit_typed!(&*writer, child_epoch, 4, vec![Mutation::Define(wider)]).basis;
    assert_eq!(values(&child, widened, "SELECT late + more FROM app.notes").await, integers(&[14]));

    clock.advance_to(50);
    seat.maintenance().restore_to(put.system_time).await.unwrap();
    let restored = seat.maintenance().applied_head().await.unwrap().cut().basis;
    assert_eq!(values(&parent, restored, columns).await, integers(&[0]), "the restore undid the definition");
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    clock.advance_to(60);
    let again = submit_typed!(seat.handle(), epoch, 5, vec![Mutation::Define(notes_with_late(8))]).basis;
    assert_eq!(values(&parent, again, late).await, integers(&[8]));
    assert_eq!(values(&child, widened, late).await, integers(&[7]), "the fork keeps its own");
}

#[tokio::test]
async fn a_feed_tells_each_new_definition_before_its_rows_and_goes_on_over_a_drop() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::{model::{ColumnDef, ColumnType, IndexDef, IndexKind}, submit::{EraseUnits, Mutation}};
    use rtdb_value::labels::{LabelScope, ReaderScope, Visibility};

    let (cell, clock, _, seat) = clocked_writer().await;
    let database = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let epoch = seat.handle().adapter_writer().await.unwrap().epoch;
    let commit = async |retry: u8, ops: Vec<Mutation>| {
        clock.advance_by(10);
        submit_typed!(seat.handle(), epoch, retry, ops).basis.position()
    };
    let Mutation::Define(first) = notes_definition() else { unreachable!() };
    let mut indexed = first.clone();
    indexed.indexes.push(IndexDef {
        name: "by_text".into(),
        kind: IndexKind::Text {
            column: "text".into(), analyzer: "english_stop".to_owned().try_into().unwrap(), filter_fields: vec!["text".into()],
        },
    });
    let mut wider = indexed.clone();
    wider.columns.push(ColumnDef { name: "more".into(), ty: ColumnType::Utf8, nullable: true, backfill: None });
    let mut again = first.clone();
    again.columns = vec![ColumnDef { name: "other".into(), ty: ColumnType::Utf8, nullable: true, backfill: None }];
    let Mutation::Put { table, mut row } = note_write(b"a", Some("old")) else { unreachable!() };
    row.units = BTreeSet::from([[&rtdb_value::unit_digest::HOME_UNIT_PREFIX.to_be_bytes()[..], b"old"].concat()]);
    let unit = row.units.clone();
    let other_put = {
        let mut row = row.clone();
        (row.units, row.columns) = (BTreeSet::new(), Default::default());
        Mutation::Put { table: table.clone(), row }
    };

    let defined = commit(1, vec![Mutation::Define(first)]).await;
    commit(2, vec![Mutation::Define(indexed)]).await;
    let widened = commit(3, vec![Mutation::Define(wider.clone())]).await;
    // A visibility is declared before the first row.
    let governed = commit(4, vec![Mutation::DefineGoverned { def: wider, visibility: Visibility { column: rtdb_typed::model::PLACE.into() } }]).await;
    let first_row = commit(5, vec![Mutation::Put { table, row }]).await;
    let dropped = commit(6, vec![Mutation::DropTable { table: notes(), permit: [7; 32] }]).await;
    let redefined = commit(7, vec![Mutation::Define(again), other_put]).await;
    cell.pass_writes();
    let erased = commit(8, vec![Mutation::Erase(EraseUnits { units: unit, permit: [5; 32], hold: None, requested_at: None })]).await;

    let cancellation = CancellationToken::new();
    let page = async |scope: ReaderScope, after| {
        let read = database.adapter_feed_definition(&notes(), after, false).await.unwrap();
        let request = AdapterChangesRequest {
            columns: None, table: notes().table_ref(), ranges: Vec::new(), after, after_event: None,
            pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, through: Some(read.through), scope,
        };
        let AdapterChanges::Touches { touches, through, .. } = database.adapter_changes(request, &cancellation).await.unwrap()
            else { panic!("the history is whole") };
        let columns = read.defined.map(|defined| defined.def.columns.len());
        (columns, through, touches)
    };
    let schema = |touches: &[rtdb_database::feeds::AdapterTouch]| touches.iter()
        .filter(|touch| touch.change == AdapterChange::Schema).map(|touch| touch.at).collect::<Vec<_>>();

    let (columns, through, touches) = page(ReaderScope::Unrestricted, 0).await;
    assert_eq!((columns, through), (Some(2), dropped - 1), "the page before a drop reads the dropped table");
    assert_eq!(schema(&touches), [defined, widened, governed], "an index is storage alone");
    assert_eq!(touches.last().unwrap().at, first_row);

    let (columns, through, touches) = page(ReaderScope::Unrestricted, through).await;
    assert_eq!((columns, through), (Some(1), erased));
    assert_eq!(schema(&touches), [dropped, redefined]);
    let of_redefinition = touches.iter().filter(|touch| touch.at == redefined).collect::<Vec<_>>();
    let [definition, put] = of_redefinition.as_slice() else { panic!("a definition and a put: {of_redefinition:?}") };
    assert_eq!(definition.change, AdapterChange::Schema, "the definition goes before the rows of its commit");
    assert!(matches!(put.change, AdapterChange::Put { .. }));
    assert!(put.before.is_empty() && put.origin == rtdb_typed::changes::PutOrigin::Written { masked: false }, "a row of the dropped table is not replaced");
    assert!(!touches.iter().any(|touch| touch.at == erased && matches!(touch.change, AdapterChange::Put { .. })));

    let stranger = ReaderScope::scoped(LabelScope { read: BTreeSet::from([b"unused".to_vec()]), ..LabelScope::default() });
    let (_, _, touches) = page(stranger, 0).await;
    assert_eq!(schema(&touches), [defined, widened, governed], "a reader whom the declaration excludes is told of it");
    assert!(touches.iter().all(|touch| touch.change == AdapterChange::Schema || !touch.visible && touch.before.is_empty()));
    assert_eq!(database.adapter_feed_definition(
        &rtdb_typed::model::TableName::new("app", "missing").unwrap(), 0, false,
    ).await.err().unwrap().code, rtdb_typed::read::unknown_table(&notes()).code);
}

#[tokio::test]
async fn adapter_changes_of_one_place_page_by_its_own_receipts_and_equal_the_table_feed() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, AdapterTouch, PlaceRows, read_adapter_changes};
    use rtdb_typed::{filter::{Column, Filter}, submit::{EraseUnits, Mutation}};
    use rtdb_value::{labels::ReaderScope, place::{place_key_range, row_key}, value::Value};

    let at_place = |place: &[u8], id: &[u8], text: Option<&str>| match note_write(id, text) {
        Mutation::Put { table, mut row } => { row.place = place.to_vec(); Mutation::Put { table, row } }
        Mutation::Delete { table, id, units, .. } => Mutation::Delete { table, place: place.to_vec(), id, units },
        _ => unreachable!(),
    };
    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(2);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let beside = rtdb_typed::model::TableName::new("app", "beside").unwrap();
    let Mutation::Define(definition) = notes_definition() else { unreachable!() };
    let other = Mutation::Define(rtdb_typed::model::TableDef { table: beside.clone(), ..definition.clone() });
    submit_typed!(&writer, epoch, 1, vec![Mutation::Define(definition), other]);
    clock.advance_by(10);
    let start = submit_typed!(&writer, epoch, 2, vec![
        at_place(b"site", b"a", Some("old")), at_place(b"site", b"b", Some("old")), at_place(b"site", b"quiet", Some("old")),
    ]).basis.position();
    writer.retained_root(None).await.unwrap();
    for retry in 3..9 {
        clock.advance_by(10);
        submit_typed!(&writer, epoch, retry, vec![at_place(b"busy", &[retry], Some("noise"))]);
    }
    clock.advance_by(10);
    let changed = submit_typed!(&writer, epoch, 9, vec![at_place(b"site", b"a", Some("new"))]).basis.position();
    clock.advance_by(10);
    let removed = submit_typed!(&writer, epoch, 10, vec![at_place(b"site", b"b", None)]).basis.position();
    clock.advance_by(10);
    // Another table writes the same place and the same row id, and the feed of this table tells of neither.
    let Mutation::Put { row, .. } = at_place(b"site", b"a", Some("other table")) else { unreachable!() };
    let quiet = submit_typed!(&writer, epoch, 11, vec![
        at_place(b"busy", b"last", Some("noise")), Mutation::Put { table: beside.clone(), row },
    ]).basis.position();

    let seat = Seat::new(writer);
    let files = seat.handle().files();
    let site = AdapterChangesRequest {
        columns: None, table: notes().table_ref(), ranges: vec![place_key_range(b"site").unwrap()], after: start,
        after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, through: None, scope: ReaderScope::Unrestricted,
    };
    let page = async |request: &AdapterChangesRequest| {
        let head = seat.handle().applied_head().await.unwrap().unmasked();
        let AdapterChanges::Touches { touches, through, through_event, .. } =
            read_adapter_changes(&head, &files, request).await.unwrap() else { panic!("the window is retained") };
        (touches, through, through_event)
    };
    let of_site = |touches: Vec<AdapterTouch>| touches.into_iter()
        .filter(|touch| touch.key.starts_with(&row_key(b"site", b""))).collect::<Vec<_>>();

    let (delta, through, _) = page(&site).await;
    assert_eq!(through, quiet);
    assert_eq!(delta, of_site(page(&AdapterChangesRequest { ranges: Vec::new(), ..site.clone() }).await.0));
    let [update, deletion] = delta.as_slice() else { panic!("two edits of the place: {delta:?}") };
    assert_eq!((update.at, &update.key), (changed, &row_key(b"site", b"a")));
    assert!(matches!(&update.change, AdapterChange::Put { cells, .. } if cells.get("text") == Some(&Value::Utf8("new".into()))));
    assert_eq!(update.before[0].1.get("text"), Some(&Value::Utf8("old".into())));
    assert!(update.transition_cut.is_some());
    assert_eq!((deletion.at, &deletion.key, &deletion.change), (removed, &row_key(b"site", b"b"), &AdapterChange::Delete));
    assert_eq!(deletion.before[0].1.get("text"), Some(&Value::Utf8("old".into())));

    let (positioned, through, through_event) = page(&AdapterChangesRequest { scan_events: Some(1), holds_nothing_at: None, ..site.clone() }).await;
    assert_eq!((positioned, through, through_event), (delta.clone(), quiet, None), "other places never end this page");
    let resumed = AdapterChangesRequest { after: changed, after_event: Some(update.event_key), ..site.clone() };
    assert_eq!(page(&resumed).await.0, delta);

    let pinning = |id: &[u8]| AdapterChangesRequest {
        pinned_rows: std::collections::BTreeMap::from([(b"site".to_vec(), PlaceRows::Named(BTreeSet::from([id.to_vec()])))]), ..site.clone()
    };
    let selecting = |prefix: &[u8]| AdapterChangesRequest {
        pinned_rows: std::collections::BTreeMap::from([(b"site".to_vec(), PlaceRows::Selected(vec![Filter::Prefix {
            column: Column::Id, prefix: rtdb_typed::model::Value::Binary(prefix.to_vec()),
        }]))]), ..site.clone()
    };
    let by_prefix: [(&[u8], &[AdapterTouch]); 4] = [(b"a", &delta[..1]), (b"b", &delta[1..]), (b"", &delta), (b"q", &[])];
    for (prefix, expected) in by_prefix {
        let (touches, through, through_event) = page(&selecting(prefix)).await;
        assert_eq!((touches.as_slice(), through, through_event), (expected, quiet, None), "a row that no filter can select is left out");
    }
    let rows: [(&[u8], &[AdapterTouch]); 4] = [(b"a", &delta[..1]), (b"b", &delta[1..]), (b"quiet", &[]), (b"absent", &[])];
    for scan_events in [None, Some(1)] {
        for (id, expected) in rows {
            let (touches, through, through_event) = page(&AdapterChangesRequest { scan_events, ..pinning(id) }).await;
            assert_eq!((touches.as_slice(), through, through_event), (expected, quiet, None), "another row neither appears nor ends the page");
        }
    }

    clock.advance_by(10);
    let Mutation::Put { table, mut row } = at_place(b"site", b"hidden", Some("private")) else { unreachable!() };
    row.units.insert(b"unit/site".to_vec());
    let private = submit_typed!(seat.handle(), epoch, 12, vec![Mutation::Put { table, row }]).basis.position();
    clock.advance_by(10);
    cell.pass_writes();
    let erased = submit_typed!(seat.handle(), epoch, 13, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/site".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]).basis.position();
    let pinned = page(&AdapterChangesRequest { after: private, ..pinning(b"a") }).await;
    let (erasure, through, through_event) = page(&AdapterChangesRequest { after: private, ..site.clone() }).await;
    assert_eq!(pinned, (erasure.clone(), through, through_event), "pinned rows never change an erase's receipts");
    let selected = page(&AdapterChangesRequest { after: private, ..selecting(b"a") }).await;
    assert_eq!(selected, pinned, "nor do filters");
    assert!(through >= erased);
    assert!(erasure.iter().any(|touch| touch.at == erased && matches!(touch.change, AdapterChange::Erase { .. })),
        "an erase that no keyed route names still reaches the place: {erasure:?}");
}

#[tokio::test]
async fn adapter_changes_keep_the_receipted_slot_and_resend_the_survivor_at_the_erase() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest};
    use rtdb_typed::submit::{EraseUnits, Mutation};

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(2);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let table = notes().table_ref();
    let start = submit_typed!(&writer, epoch, 9, vec![notes_definition()]).basis.position();
    let Mutation::Put { table: named, mut row } = note_write(b"one", Some("private")) else { unreachable!() };
    row.units.insert(b"unit/erase".to_vec());
    clock.advance_to(110);
    let private = submit_typed!(&writer, epoch, 1, vec![Mutation::Put { table: named, row }]).basis.position();
    clock.advance_to(120);
    let public = submit_typed!(&writer, epoch, 2, vec![
        note_write(b"one", Some("public")),
        note_write(b"masked-head", Some("older")),
    ]).basis.position();
    let Mutation::Put { table: named, mut row } = note_write(b"masked-head", Some("private")) else { unreachable!() };
    row.units.insert(b"unit/erase".to_vec());
    clock.advance_to(125);
    let masked = submit_typed!(&writer, epoch, 5, vec![Mutation::Put { table: named, row }]).basis.position();
    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let request = AdapterChangesRequest {
        columns: None, table, ranges: Vec::new(), after: start, through: Some(private), after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: ReaderScope::Unrestricted,
    };
    let cancel = CancellationToken::new();
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(request.clone(), &cancel).await.unwrap()
        else { panic!("first change page") };
    let event_key = touches[0].event_key;
    assert!(matches!(touches[0].change, AdapterChange::Put { .. }));

    clock.advance_to(130);
    cell.pass_writes();
    let erased = submit_typed!(seat.handle(), epoch, 3, vec![Mutation::Erase(EraseUnits {
        units: BTreeSet::from([b"unit/erase".to_vec()]), permit: [9; 32], hold: None,
        requested_at: None,
    })]).basis.position();
    clock.advance_to(140);
    submit_typed!(seat.handle(), epoch, 4, vec![note_write(b"one", Some("later"))]);
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(request.clone(), &cancel).await.unwrap()
        else { panic!("address-only change page") };
    let [redacted] = touches.as_slice() else { panic!("preserved event slot") };
    assert_eq!(redacted.at, private);
    assert_eq!(redacted.event_key, event_key);
    assert_eq!(redacted.key, rtdb_value::place::row_key(b"public", b"one"));
    assert_eq!(redacted.change, AdapterChange::ErasedImage);
    assert!(redacted.visible && redacted.before.is_empty());

    assert!(public < masked && masked < erased);
    let request = AdapterChangesRequest { after: masked, through: Some(erased), ..request };
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(request, &cancel).await.unwrap()
        else { panic!("erase batch") };
    let [first, second, survivor] = touches.as_slice() else { panic!("expected two erases and a survivor: {touches:?}") };
    assert!(touches.iter().all(|touch| touch.at == erased && touch.visible && touch.before.is_empty()));
    assert!(first.event_key < second.event_key && second.event_key < survivor.event_key);
    let key = rtdb_value::place::row_key(b"public", b"one");
    let masked_key = rtdb_value::place::row_key(b"public", b"masked-head");
    assert_eq!(BTreeSet::from([&first.key, &second.key]), BTreeSet::from([&key, &masked_key]));
    for touch in [first, second] {
        let end = [touch.key.as_slice(), &[0u8]].concat();
        assert_eq!(touch.change, AdapterChange::Erase { end: Some(end) });
    }
    assert_eq!(survivor.key, key);
    let AdapterChange::Put { cells, .. } = &survivor.change else { panic!("expected a surviving put") };
    assert_eq!(cells.get("text"), Some(&rtdb_value::value::Value::Utf8("public".into())));
}

#[tokio::test]
async fn adapter_read_reports_genesis_census_register_identity() {
    use rtdb_format::census::{CensusGroup, CensusRegister};

    let cell = HostedCell::new(Arc::new(|| Timestamp(100)));
    let id = Uuid::from_u128(101);
    let register = CensusRegister::new(3, vec![
        CensusGroup { name: "data".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"d".to_vec()) },
        CensusGroup { name: "search".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"s".to_vec()) },
    ]).unwrap();
    let birth = fixtures::lineage::empty_birth(register.clone());
    cell.logs().bear(id, &birth).await.unwrap();

    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();
    for at in [None, Some(0)] {
        let (read, _) = reader.adapter_read(vec![], at, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        assert_eq!(read.cut.basis.position(), 0);
        assert_eq!(read.register.version(), register.version());
        assert_eq!(read.register.digest(), register.digest());
    }
}

#[tokio::test]
async fn adapter_read_tracks_census_register_identity_across_edits_and_historical_cuts() {
    use rtdb_format::census::{CensusGroup, CensusRegister};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(102);
    let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }]).unwrap();
    let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }]).unwrap();
    let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"c".to_vec()) }]).unwrap();
    let birth = fixtures::lineage::empty_birth(r1.clone());
    cell.logs().bear(id, &birth).await.unwrap();

    let mut writer = cell.writer(id, 1).await;
    let cut1 = writer.transact(note(1, 1, "before-edit")).await.unwrap();
    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();

    // Reader before the first edit observes R1 at head.
    let (before, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!(before.cut.basis.position(), cut1.basis.position());
    assert_eq!((before.register.version(), before.register.digest()), (r1.version(), r1.digest()));

    // Edit to R2: the same reader now sees R2 at head, and R1 at the pre-edit cut.
    writer.edit_census_register(r2.clone()).await.unwrap();
    let (after_edit_head, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((after_edit_head.register.version(), after_edit_head.register.digest()), (r2.version(), r2.digest()));
    let (at_cut1_before_tx2, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((at_cut1_before_tx2.register.version(), at_cut1_before_tx2.register.digest()), (r1.version(), r1.digest()));

    // Commit tx2 under R2, then edit to R3 and commit tx3 under R3.
    clock.store(200, Ordering::SeqCst);
    let cut2 = writer.transact(note(2, 2, "under-r2")).await.unwrap();
    writer.edit_census_register(r3.clone()).await.unwrap();
    clock.store(300, Ordering::SeqCst);
    let cut3 = writer.transact(note(3, 3, "under-r3")).await.unwrap();

    for (at, expected) in [
        (Some(cut1.basis.position()), &r1),
        (Some(cut2.basis.position()), &r2),
        (Some(cut3.basis.position()), &r3),
        (None, &r3),
    ] {
        let (read, _) = reader.adapter_read(vec![], at, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
    }
}

#[tokio::test]
async fn adapter_read_inherits_census_register_identity_for_native_and_filtered_forks() {
    use rtdb_format::census::{CensusGroup, CensusRegister};
    use rtdb_history::fork_filter::ForkFilter;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let parent_id = Uuid::from_u128(103);
    let native_before_edit = Uuid::from_u128(104);
    let native_at_head = Uuid::from_u128(105);
    let filtered_before_edit = Uuid::from_u128(106);
    let filtered_after_edit = Uuid::from_u128(107);

    let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }]).unwrap();
    let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }]).unwrap();
    let birth = fixtures::lineage::empty_birth(r1.clone());
    cell.logs().bear(parent_id, &birth).await.unwrap();

    let mut parent = cell.writer(parent_id, 1).await;
    let cut1 = parent.transact(note(1, 1, "first")).await.unwrap();
    parent.edit_census_register(r2.clone()).await.unwrap();
    clock.store(200, Ordering::SeqCst);
    let cut2 = parent.transact(note(2, 2, "second")).await.unwrap();
    let parked = parent.park_cold().await.unwrap();
    parent.seal_parked(parked).await.unwrap();

    let parent_reader = cell.storage().reader_database(parent_id).await.unwrap();
    parent_reader.load_newest_root().await.unwrap();
    let cancel = CancellationToken::new();

    // Native fork at the pre-edit cut inherits R1.
    fixtures::lineage::adopt_native_fork(&cell, &parent_reader, native_before_edit, Some(cut1.basis.position())).await;
    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(native_before_edit).await)), Arc::clone(&cell.memory));
    let (read, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((read.register.version(), read.register.digest()), (r1.version(), r1.digest()));

    // Native fork at head inherits R2 and keeps R1 at the inherited pre-edit cut.
    fixtures::lineage::adopt_native_fork(&cell, &parent_reader, native_at_head, None).await;
    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(native_at_head).await)), Arc::clone(&cell.memory));
    let (head_read, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((head_read.register.version(), head_read.register.digest()), (r2.version(), r2.digest()));
    let (past_read, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((past_read.register.version(), past_read.register.digest()), (r1.version(), r1.digest()));

    // Filtered fork at the pre-edit cut inherits R1; filtered fork at the post-edit cut inherits R2.
    let filter = ForkFilter::family(rtdb_value::id::TableRef::new("public", "kv"), b"a").unwrap();
    for (child, cut, expected) in [
        (filtered_before_edit, cut1, &r1),
        (filtered_after_edit, cut2, &r2),
    ] {
        let at = rtdb_value::coord::TimedCut { basis: cut.basis, system_time: cut.system_time };
        fixtures::lineage::adopt_filtered_fork(&cell, &parent_reader, child, at, &filter).await;
        let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(child).await)), Arc::clone(&cell.memory));
        let (read, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
    }
}

#[tokio::test]
async fn adapter_read_preserves_census_register_identity_across_restores() {
    use rtdb_format::census::{CensusGroup, CensusRegister};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(108);
    let r1 = CensusRegister::new(1, vec![CensusGroup { name: "a".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"a".to_vec()) }]).unwrap();
    let r2 = CensusRegister::new(2, vec![CensusGroup { name: "b".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"b".to_vec()) }]).unwrap();
    let r3 = CensusRegister::new(3, vec![CensusGroup { name: "c".into(), table: rtdb_value::id::TableRef::new("app", "rows"), selector: rtdb_value::place::Selector::Family(b"c".to_vec()) }]).unwrap();
    let birth = fixtures::lineage::empty_birth(r1.clone());
    cell.logs().bear(id, &birth).await.unwrap();

    let mut writer = cell.writer(id, 1).await;
    let cut1 = writer.transact(note(1, 1, "first")).await.unwrap();
    writer.edit_census_register(r2.clone()).await.unwrap();
    clock.store(200, Ordering::SeqCst);
    let cut2 = writer.transact(note(2, 2, "second")).await.unwrap();
    writer.edit_census_register(r3.clone()).await.unwrap();
    clock.store(300, Ordering::SeqCst);
    writer.transact(note(3, 3, "third")).await.unwrap();

    let reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    let cancel = CancellationToken::new();

    writer.restore_to(cut2.system_time).await.unwrap();
    let (head_after_first, _) = reader.adapter_read(vec![], None, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((head_after_first.register.version(), head_after_first.register.digest()), (r3.version(), r3.digest()));
    let (at_cut1, _) = reader.adapter_read(vec![], Some(cut1.basis.position()), rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    assert_eq!((at_cut1.register.version(), at_cut1.register.digest()), (r1.version(), r1.digest()));

    let parked = writer.park_cold().await.unwrap();
    let cold = writer.seal_parked(parked).await.unwrap();
    let log = cell.logs().database_log(Arc::new(cell.logs().handle(1)), id);
    let restorer = cell.storage().reader_database(id).await.unwrap();
    let (restored, _) = restorer.restore_cold(&log, cut1.system_time, cold.version).await.unwrap();
    let marker = restored.value.recorded().0;
    let cold_reader = HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory));
    for at in [None, Some(marker), Some(cut1.basis.position())] {
        let (read, _) = cold_reader.adapter_read(vec![], at, rtdb_database::feeds::AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, &cancel, false).await.unwrap();
        let expected = if at == Some(cut1.basis.position()) { &r1 } else { &r3 };
        assert_eq!((read.register.version(), read.register.digest()), (expected.version(), expected.digest()));
    }
}

#[tokio::test]
async fn hosted_as_of_restore_interval_agrees_across_read_fork_and_reopened_history() {
    use rtdb_fold_persisted::persisted::history::ForkFrom;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let db = Uuid::from_u128(9091);
    cell.create(db).await;
    let mut writer = cell.writer(db, 1).await;
    let cap = writer.transact(note(1, 1, "survives")).await.unwrap();
    clock.fetch_add(100, Ordering::SeqCst);
    let undone = writer.transact(note(2, 2, "undone")).await.unwrap();
    clock.fetch_add(100, Ordering::SeqCst);
    writer.restore_to(cap.system_time).await.unwrap();
    let fold = writer.applied_head().await.unwrap();
    let marker = fold.meta.restores().last().unwrap();
    let commit = marker.marker_commit.unwrap();
    assert!(cap.system_time < undone.system_time && undone.system_time < commit);

    let child = Uuid::from_u128(9092);
    let fork = writer.fork_root(child, ForkFrom::AsOf(undone.system_time)).await.unwrap_err();
    let restore = writer.restore_to(undone.system_time).await.unwrap_err();
    for refusal in [fork, restore] {
        assert_eq!(refusal.code.name, rtdb_value::error::CUT_UNDONE);
        assert_eq!(refusal.context["restored-marker"], marker.at);
        assert_eq!(refusal.context["cap-position"], marker.position);
    }

    let read = |handle: DatabaseHandle| async move {
        let head = handle.applied_head().await.unwrap().unmasked();
        let files = handle.files();
        let cut_at = |time| ReadSelector::as_of(time);
        let interior = rtdb_database::read_capture::resolve(&head, &files, cut_at(undone.system_time)).await.unwrap_err();
        assert_eq!(interior.code.name, rtdb_value::error::CUT_UNDONE);
        assert_eq!(interior.context["restored-marker"], marker.at);
        assert_eq!(interior.context["cap-position"], marker.position);
        let at_marker = rtdb_database::read_capture::resolve(&head, &files, cut_at(commit)).await.unwrap();
        assert!(at_marker.basis.position() >= marker.at);
        assert_eq!(at_marker.recorded_time, Some(cap.system_time));
        assert!(at_marker.order_time().unwrap().timestamp() >= undone.system_time);
        let exact_marker = Basis::new(db.into_bytes(), marker.at);
        assert_eq!(rtdb_database::read_capture::exact(&head, &files, exact_marker).await.unwrap().basis, exact_marker);
    };
    read(DatabaseHandle::open(Arc::new(cell.reader(db).await))).await;
    let parked = writer.park_cold().await.unwrap();
    writer.seal_parked(parked).await.unwrap();
    read(DatabaseHandle::open(Arc::new(cell.reader(db).await))).await;
}

#[tokio::test]
async fn a_time_pin_inside_an_undone_interval_keeps_the_floor_at_the_restore_cap() {
    use rtdb_tx::floor::{FloorClamp, FloorHolder};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let db = Uuid::from_u128(9093);
    cell.create(db).await;
    let writer = cell.writer(db, 1).await;
    let first = writer.transact(note(1, 1, "survives")).await.unwrap();
    clock.fetch_add(100, Ordering::SeqCst);
    let undone = writer.transact(note(2, 2, "undone")).await.unwrap();
    clock.fetch_add(100, Ordering::SeqCst);
    writer.restore_to(first.system_time).await.unwrap();
    let restored = writer.applied_head().await.unwrap();
    let marker = restored.meta.restores().last().unwrap();
    let cap = Basis::new(db.into_bytes(), marker.position);
    assert!(cap.position() < undone.basis.position());
    assert!(marker.cap < undone.system_time && undone.system_time < marker.marker_commit.unwrap());
    clock.fetch_add(100, Ordering::SeqCst);
    let survivor = writer.transact(note(3, 3, "new")).await.unwrap();

    writer.pin_time("inside", undone.system_time, Timestamp(10_000)).await.unwrap();
    let requested = survivor.basis.position();
    let raised = writer.raise_floor(requested).await.unwrap();
    assert_eq!(raised.clamp, Some(FloorClamp { holder: FloorHolder::Hold, at: cap.position() }));
    assert_eq!(raised.raised_to, cap.position());
    assert!(raised.floor.position <= cap.position());

    let handle = DatabaseHandle::open(Arc::new(cell.reader(db).await));
    let head = handle.applied_head().await.unwrap().unmasked();
    let files = handle.files();
    assert_eq!(rtdb_database::read_capture::exact(&head, &files, cap).await.unwrap().basis, cap);
    let refused = rtdb_database::read_capture::resolve(&head, &files, ReadSelector::as_of(undone.system_time)).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_UNDONE);
    assert_eq!(refused.context["cap-position"], cap.position());

    writer.release_pin("inside").await.unwrap();
    let released = writer.raise_floor(requested).await.unwrap();
    assert_eq!(released.clamp, None);
    assert_eq!(released.raised_to, requested);
}

#[tokio::test]
async fn undone_positions_refuse_cut_undone_across_reads_and_nested_restores() {
    use rtdb_database::feeds::AdapterReadEvidence;

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let clock = Arc::clone(&clock);
        Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(91);
    cell.create(id).await;
    let mut writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 9, vec![notes_definition()]);
    macro_rules! put {
        ($retry:expr, $value:expr) => {{
            clock.fetch_add(100, Ordering::SeqCst);
            submit_typed!(&writer, epoch, $retry, vec![note_write(b"k", Some($value))])
        }};
    }
    async fn value_at(reader: &Attachment, at: Option<u64>, cancel: &CancellationToken) -> rtdb_value::error::Result<String> {
        let (page, _) = reader.placed().adapter_read(vec![notes_rows(1, false, None)], at, AdapterReadEvidence::None, &rtdb_value::labels::ReaderScope::Unrestricted, cancel, false).await?;
        Ok(note_text(&answered_rows(&page).0[0].0).expect("the note has text").to_owned())
    }

    let first = put!(1, "one");
    writer.flush().await.unwrap();
    let second = put!(2, "two");
    writer.flush().await.unwrap();
    let third = put!(3, "three");
    writer.flush().await.unwrap();

    let reader = Attachment::new(HostedDatabase::new(DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await)), Arc::clone(&cell.memory)));
    let cancel = CancellationToken::new();

    // Before any restore, reads at p1, p2, p3 each return S_p.
    assert_eq!(value_at(&reader, Some(first.basis.position()), &cancel).await.unwrap(), "one");
    assert_eq!(value_at(&reader, Some(second.basis.position()), &cancel).await.unwrap(), "two");
    assert_eq!(value_at(&reader, Some(third.basis.position()), &cancel).await.unwrap(), "three");

    let held = reader.query().admit(ReadSelector::exact(first.basis), first.system_time, &cancel).await.unwrap();
    let delivery = InflightBasis::of(&held);
    reader.placed().check_erased_since(&delivery, &cancel).await.unwrap();

    // First in-place restore back to `second`: positions in (second, m1) become undone.
    writer.restore_to(second.system_time).await.unwrap();
    let m1 = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
    assert_eq!(writer.applied_head().await.unwrap().meta.restores().last().unwrap().previous_marker, None);
    assert!(second.basis.position() < third.basis.position() && third.basis.position() < m1);

    let handle1 = DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await));
    let head1 = handle1.coalesced_head().await.unwrap().unmasked();
    let files1 = handle1.files();
    let exact_refused = rtdb_database::read_capture::exact(&head1, &files1, third.basis).await.unwrap_err();
    assert_eq!(exact_refused.code.name, rtdb_value::error::CUT_UNDONE);
    assert_eq!(rtdb_database::read_capture::resolve(&head1, &files1, ReadSelector::as_of(first.system_time)).await.unwrap().basis, first.basis);
    assert_eq!(rtdb_database::read_capture::resolve(&head1, &files1, ReadSelector::as_of(second.system_time)).await.unwrap().basis, second.basis);

    let reader_after_first = Attachment::new(HostedDatabase::new(handle1, Arc::clone(&cell.memory)));
    assert_eq!(reader_after_first.placed().check_erased_since(&delivery, &cancel).await.unwrap_err().code.name,
        "rtdb/erased-since-basis");
    let refused = value_at(&reader_after_first, Some(third.basis.position()), &cancel).await.unwrap_err();
    assert_eq!(refused.code.name, rtdb_value::error::CUT_UNDONE, "after restore, reading p in (cap, marker) refuses Undone and never returns S_cap");
    assert_eq!(refused.context["restored-marker"], m1);
    assert_eq!(refused.context["cap-position"], second.basis.position());

    // Positions at or below cap read the exact same state before and after, across exact and as-of reads.
    assert_eq!(value_at(&reader_after_first, Some(first.basis.position()), &cancel).await.unwrap(), "one");
    assert_eq!(value_at(&reader_after_first, Some(second.basis.position()), &cancel).await.unwrap(), "two");
    assert_eq!(value_at(&reader_after_first, None, &cancel).await.unwrap(), "two");
    assert_eq!(value_at(&reader_after_first, Some(m1), &cancel).await.unwrap(), "two");

    // Write above m1, then apply a second nested restore back to `first`.
    let fourth = put!(4, "four");
    writer.flush().await.unwrap();
    writer.restore_to(first.system_time).await.unwrap();
    let m2 = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
    assert_eq!(writer.applied_head().await.unwrap().meta.restores().last().unwrap().previous_marker, Some(m1), "nested restore links its predecessor marker");

    let handle2 = DatabaseHandle::open(std::sync::Arc::new(cell.reader(id).await));
    let head2 = handle2.coalesced_head().await.unwrap().unmasked();
    let files2 = handle2.files();
    for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
        let exact_err = rtdb_database::read_capture::exact(
            &head2, &files2, Basis::new(first.basis.database_id(), undone_pos),
        ).await.unwrap_err();
        assert_eq!(exact_err.code.name, rtdb_value::error::CUT_UNDONE);
    }
    assert_eq!(rtdb_database::read_capture::resolve(&head2, &files2, ReadSelector::as_of(first.system_time)).await.unwrap().basis, first.basis);

    let reader_after_second = Attachment::new(HostedDatabase::new(handle2, Arc::clone(&cell.memory)));
    for undone_pos in [second.basis.position(), third.basis.position(), m1, fourth.basis.position()] {
        let err = value_at(&reader_after_second, Some(undone_pos), &cancel).await.unwrap_err();
        assert_eq!(err.code.name, rtdb_value::error::CUT_UNDONE, "nested restore refuses pos {undone_pos}");
        assert_eq!(err.context["restored-marker"], m2);
        assert_eq!(err.context["cap-position"], first.basis.position());
    }
    assert_eq!(value_at(&reader_after_second, Some(first.basis.position()), &cancel).await.unwrap(), "one");
    assert_eq!(value_at(&reader_after_second, None, &cancel).await.unwrap(), "one");
    assert_eq!(value_at(&reader_after_second, Some(m2), &cancel).await.unwrap(), "one");
}


#[tokio::test]
async fn typed_memory_and_durable_paths_answer_the_same_pages_guards_and_interests() {
    use rtdb_database::feeds::{AdapterChanges, AdapterChangesRequest, AdapterReadEvidence};
    use rtdb_typed_memory::memory::MemoryDatabase;
    use rtdb_typed::{interest::Selection, query::Answer, submit::{Evidence, Guard, Refusal}};
    use rtdb_value::labels::ReaderScope;

    let (cell, clock) = HostedClock::new(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut memory = MemoryDatabase::create(*id.as_bytes(), [7; 32]);
    let authority = DecisionVisibility::unrestricted();
    let scope = ReaderScope::Unrestricted;
    let mut cuts = Vec::new();
    for (number, operations) in [
        vec![notes_definition()],
        vec![note_write(b"a", Some("fox")), note_write(b"b", Some("owl"))],
        vec![note_write(b"a", Some("owl"))],
    ].into_iter().enumerate() {
        let request = typed_submit(*id.as_bytes(), number as u8, operations);
        let receipt = writer.adapter_submit(epoch, [4; 32], request.clone(), None, authority.clone()).await.unwrap().0;
        assert!(matches!(&receipt.adapter, Some(Evidence::Applied { .. })), "{:?}", receipt.adapter);
        assert!(matches!(memory.submit(&request, [4; 32], &authority, receipt.system_time).unwrap(), Evidence::Applied { .. }));
        cuts.push((receipt.basis.position(), memory.cut().basis.position()));
        if number == 1 {
            let (through, _) = writer.retained_root(None).await.unwrap();
            assert!(through >= receipt.basis.position());
        }
        clock.advance_by(10);
    }
    let mut guard = typed_submit(*id.as_bytes(), 10, vec![note_write(b"c", Some("fox"))]);
    guard.guards.push(Guard::Absent { predicate: notes_rows(1, false, None).predicate });
    assert!(matches!(memory.submit(&guard, [4; 32], &authority, clock.now()), Err(Refusal::AssertFailed { guard: 0, competitor: Some(_) })));
    let refusal = writer.adapter_submit(epoch, [4; 32], guard, None, authority).await.unwrap().0;
    assert!(matches!(refusal.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(_) }))));
    let seat = Seat::new(writer);
    let driver = HostedDatabase::new(Arc::clone(seat.handle()), Arc::clone(&cell.memory));
    let cancellation = CancellationToken::new();
    let mut after = None;
    for _ in 0..2 {
        let query = notes_rows(1, false, after.take());
        let (durable, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancellation, false).await.unwrap();
        let embedded = memory.read(&[query], None, &scope, 1 << 20, clock.now(), None).await.unwrap();
        let (durable, next) = answered_rows(&durable);
        let Answer::Rows { rows, resume } = &embedded.result.answers[0].answer else { panic!("embedded rows") };
        assert_eq!(durable.iter().map(|(row, _)| row).collect::<Vec<_>>(), rows.iter().map(|(row, _)| row).collect::<Vec<_>>());
        assert_eq!(&next, resume);
        after = next;
    }
    use rtdb_typed::{changes::{ChangeAction, ChangeCursor, ChangeLimits, Changes}, model::Value};
    let table = notes();
    let selection = Selection { table: table.clone(), places: BTreeSet::from([b"public".to_vec()]), families: BTreeSet::new(), filter: None, projection: rtdb_typed::interest::ChangeProjection::Full };
    let AdapterChanges::Touches { touches, .. } = driver.adapter_changes(AdapterChangesRequest {
        columns: None, table: table.table_ref(), ranges: Vec::new(), after: cuts[0].0, through: None, after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: scope.clone(),
    }, &cancellation).await.unwrap() else { panic!("durable changes") };
    let durable = touches.iter().map(|touch| touch.at).collect::<BTreeSet<_>>();
    let start = ChangeCursor::Commit(rtdb_value::coord::Version(cuts[0].1));
    let Changes::Page { groups, .. } = memory.changes(start, None, ChangeLimits::default(), &selection, &scope).unwrap()
        else { panic!("embedded changes") };
    let updated = &groups[1].events[0].change;
    assert_eq!(updated.before[0].columns.get("text"), Some(&Value::Utf8("fox".into())));
    let ChangeAction::Put(after) = &updated.action else { panic!("embedded update") };
    assert_eq!(after.columns.get("text"), Some(&Value::Utf8("owl".into())));
    let durable_update = touches.iter().find(|touch| touch.at == cuts[2].0).unwrap();
    assert_eq!(durable_update.before.len(), 1);
    assert_eq!(durable_update.before[0].1.get("text"), Some(&rtdb_value::value::Value::Utf8("fox".into())));
    let embedded = groups.into_iter().map(|group| group.at.0).collect::<BTreeSet<_>>();
    assert_eq!(cuts[1..].iter().map(|(d, m)| (durable.contains(d), embedded.contains(m))).collect::<Vec<_>>(), vec![(true, true), (true, true)]);
    assert_eq!(durable.len(), embedded.len());
}

/// Compacts and offloads until no job is offered, and gives the number of runs that were archived.
async fn compact_and_offload(cell: &HostedCell, writer: &rtdb_writer::WriterHandle, id: Uuid) -> usize {
    use rtdb_maintenance::jobs::{JobBuilder, JobKind, JobReply};

    let cancellation = CancellationToken::new();
    let mut offloads = 0usize;
    for _ in 0..64 {
        let Some(root) = writer.job_root().await.unwrap() else { break };
        let mut requests = cell.jobs().compaction_requests(id, root).await.unwrap();
        requests.extend(cell.jobs().cold_offload_requests(id, root).await.unwrap());
        let mut applied = false;
        for request in requests {
            let offload = matches!(request.job, JobKind::ColdOffload { .. });
            let reply = cell.jobs().build_reply(&request, &cancellation).await.unwrap();
            if matches!(reply, JobReply::Built(_) | JobReply::ColdOffloaded(_))
                && writer.accept_job(request, reply).await.unwrap() == Some(rtdb_catalog::Decision::Applied)
            {
                applied = true;
                offloads += usize::from(offload);
            }
        }
        if !applied { break; }
    }
    offloads
}

/// A long append-style timeline on the hosted Store: 10,000 hourly intervals of one row, written across flushes,
/// compacted and offloaded to cold runs. A write at the present, a read at the present, a read at an old hour and an
/// overlap probe all succeed: each reads the row by valid time (the window's closure), so it fits one row window
/// however long the history. Only a whole-history read, which returns every slice, refuses its row window.
#[tokio::test]
async fn a_long_hourly_timeline_is_read_and_written_by_valid_time_across_flushes_compaction_and_offload() {
    use rtdb_maintenance::{MergeConfig, compact::cold_tier::ColdTierPolicy};
    use rtdb_typed::{filter::ValidSelect, model::ValidTime, query::{Projection, Shape}, submit::{Mutation, PutRow, Term}};
    const HOUR: i64 = 3_600_000_000;
    const HOURS: i64 = 10_000;

    let wall = Arc::new(AtomicI64::new(100));
    let current = Arc::clone(&wall);
    let merge = MergeConfig::default()
        .with_cold_tier(Some(ColdTierPolicy { warm_window: Duration::ZERO, ..ColdTierPolicy::default() }))
        .with_cold_promotion_now(Some(Timestamp(2 * HOURS * HOUR)));
    let cell = HostedCell::with_merge_config(Arc::new(move || Timestamp(current.load(Ordering::SeqCst))), 1 << 30, merge);
    let clock = HostedClock { wall, logs: cell.logs().clone() };
    clock.advance_to(100);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let mut sent = 0u32;
    let mut submit = |ops: Vec<Mutation>| {
        clock.advance_by(10);
        sent += 1;
        let mut request = typed_submit(writer.database_id(), 1, ops);
        request.retry_key = rtdb_value::retry_identity::RetryIdentity::perpetual([vec![0; 12], sent.to_be_bytes().to_vec()].concat()).unwrap();
        let writer = Arc::clone(&writer);
        async move {
            writer.adapter_submit(epoch, [4; 32], request, None, DecisionVisibility::unrestricted())
                .await.map(drop).map_err(|error| format!("{error:?}"))
        }
    };
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = (true).into();
    submit(vec![Mutation::Define(definition)]).await.unwrap();
    let hourly = |hour: i64| Mutation::Put {
        table: notes(),
        row: PutRow {
            bound_debits: Default::default(),
            id: b"price".to_vec(),
            place: b"public".to_vec(),
            units: BTreeSet::new(),
            valid_from: Some(rtdb_typed::submit::Instant::At(hour * HOUR)),
            valid_to: Some(rtdb_typed::submit::Instant::At((hour + 1) * HOUR)),
            expires: None,
            columns: std::collections::BTreeMap::from([("text".into(), Term::Value(rtdb_typed::model::Value::Utf8(hour.to_string())))]),
        },
    };
    for (batch, hours) in (0..HOURS).collect::<Vec<_>>().chunks(200).enumerate() {
        submit(hours.iter().map(|&hour| hourly(hour)).collect()).await.unwrap();
        if batch % 10 == 9 {
            clock.advance_by(61_000_000);
            writer.flush().await.unwrap();
        }
    }
    clock.advance_by(61_000_000);
    writer.flush().await.unwrap();

    let offloads = compact_and_offload(&cell, &writer, id).await;
    assert!(offloads > 0, "the timeline's history is offloaded to cold runs");

    // The write at the present, after the history went cold.
    submit(vec![hourly(HOURS)]).await.expect("a write at the present is admitted however long the history");

    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::clone(&writer)), Arc::clone(&cell.memory));
    let read = |valid: ValidSelect| {
        let mut query = notes_query(Shape::PrimaryRows { project: Projection::All, limit: 1, after: None, include_system_from: false });
        query.predicate.valid = valid;
        let driver = &driver;
        async move {
            driver.adapter_read(vec![query], None, rtdb_database::feeds::AdapterReadEvidence::None,
                &ReaderScope::Unrestricted, &CancellationToken::new(), false).await
                .map(|(page, _)| answered_rows(&page).0.into_iter()
                    .map(|(row, _)| (row.valid.from / HOUR, note_text(&row).map(str::to_owned))).collect::<Vec<_>>())
                .map_err(|error| format!("{error:?}"))
        }
    };
    assert_eq!(read(ValidSelect::At(HOURS * HOUR + 7)).await.unwrap(), vec![(HOURS, Some(HOURS.to_string()))]);
    assert_eq!(read(ValidSelect::At(12 * HOUR + 7)).await.unwrap(), vec![(12, Some("12".to_owned()))]);
    assert_eq!(read(ValidSelect::Overlaps(ValidTime { from: 500 * HOUR + 1, to: Some(500 * HOUR + 2) })).await.unwrap(),
        vec![(500, Some("500".to_owned()))]);
    let whole = read(ValidSelect::All).await.expect_err("a whole-history read of the row exceeds one row window");
    assert!(whole.contains(rtdb_value::errors::ROW_PAGE_UNBOUNDED.name), "{whole}");
}

/// Each commit after the cursor writes a row whose valid time ended long before the cursor, so its run goes to the archive
/// under a date before every commit of the page.
#[tokio::test]
async fn a_change_page_holds_the_writes_into_the_past_that_were_archived() {
    use rtdb_maintenance::{MergeConfig, compact::cold_tier::ColdTierPolicy};
    const DAY: i64 = 86_400_000_000;

    let wall = Arc::new(AtomicI64::new(400 * DAY));
    let current = Arc::clone(&wall);
    let merge = MergeConfig::default()
        .with_cold_tier(Some(ColdTierPolicy { warm_window: Duration::ZERO, ..ColdTierPolicy::default() }))
        .with_cold_promotion_now(Some(Timestamp(400 * DAY)));
    let cell = HostedCell::with_merge_config(Arc::new(move || Timestamp(current.load(Ordering::SeqCst))), 1 << 30, merge);
    let clock = HostedClock { wall, logs: cell.logs().clone() };
    clock.advance_to(400 * DAY);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let after = writer.transact(write(1, "present", None)).await.unwrap().basis.position();
    let mut backfilled = Vec::new();
    for key in 2..12 {
        clock.advance_by(61_000_000);
        let mut past = write(key, "past", None);
        let RowEffect::Put { rows, .. } = &mut past.then.rows[0] else { panic!() };
        rows[0].id = EntityId::Integer(i64::from(key));
        rows[0].valid = Some(Interval::from_micros(DAY, 2 * DAY).unwrap().into());
        backfilled.push(writer.transact(past).await.unwrap().basis.position());
        writer.flush().await.unwrap();
    }

    let offloads = compact_and_offload(&cell, &writer, id).await;
    assert!(offloads > 0, "a run of the past is archived");

    let database = DatabaseHandle::open(writer);
    let applied = database.applied_head().await.unwrap();
    let head = database.admit_replica_read(&applied, None).await.unwrap().mask(&applied);
    let batches = rtdb_database::retained_batches::read_applied_batches(
        &head, &database.files(), &cell.memory, &BTreeSet::from([TableRef::new("public", "notes")]), after, u64::MAX,
    ).await.unwrap();
    assert_eq!(batches.iter().map(|batch| batch.cut.basis.position()).collect::<Vec<_>>(), backfilled);
}

/// A window that ends at one commit names the row which that commit wrote into the past, though its run is archived under a
/// date before every commit: in the adapter's `Changes` and in the read of an owner page, for a whole table and for a place.
#[tokio::test]
async fn a_window_of_the_typed_feeds_names_a_write_into_the_past_that_was_archived() {
    use rtdb_database::feeds::{AdapterChange, AdapterChanges, AdapterChangesRequest, LineClock, read_adapter_owner_changes};
    use rtdb_domain::cell::CellRange;
    use rtdb_maintenance::{MergeConfig, compact::cold_tier::ColdTierPolicy};
    use rtdb_typed::submit::{Instant, Mutation};
    const DAY: i64 = 86_400_000_000;

    struct HeadTimes;
    #[async_trait::async_trait]
    impl LineClock for HeadTimes {
        async fn time_at(&self, _: u64) -> Result<Option<Timestamp>> { Ok(None) }
    }

    let wall = Arc::new(AtomicI64::new(400 * DAY));
    let current = Arc::clone(&wall);
    let merge = MergeConfig::default()
        .with_cold_tier(Some(ColdTierPolicy { warm_window: Duration::ZERO, ..ColdTierPolicy::default() }))
        .with_cold_promotion_now(Some(Timestamp(400 * DAY)));
    let cell = HostedCell::with_merge_config(Arc::new(move || Timestamp(current.load(Ordering::SeqCst))), 1 << 30, merge);
    let clock = HostedClock { wall, logs: cell.logs().clone() };
    clock.advance_to(400 * DAY);
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut definition) = notes_definition() else { unreachable!() };
    definition.valid_mode = true.into();
    submit_typed!(&writer, epoch, 1, vec![Mutation::Define(definition)]);
    let mut backfilled = Vec::new();
    for retry in 2..12u8 {
        clock.advance_by(61_000_000);
        let row = format!("row {retry}").into_bytes();
        let mut past = note_write(&row, Some("past"));
        let Mutation::Put { row: put, .. } = &mut past else { unreachable!() };
        put.valid_from = Some(Instant::At(DAY));
        put.valid_to = Some(Instant::At(2 * DAY));
        let written = submit_typed!(&writer, epoch, retry, vec![past]).basis.position();
        backfilled.push((written, rtdb_value::place::row_key(b"public", &row)));
        writer.flush().await.unwrap();
    }
    assert!(compact_and_offload(&cell, &writer, id).await > 0, "a run of the past is archived");

    let database = DatabaseHandle::open(Arc::clone(&writer));
    let applied = database.applied_head().await.unwrap();
    let table = notes().table_ref();
    let head = database.admit_replica_read(&applied, None).await.unwrap().mask(&applied);
    let hot = |at: u64| head.state().snapshot().trie_catalog().iter_tries(&table)
        .any(|file| file.covers(Version(at - 1), Version(at)));
    let archived = backfilled.into_iter().filter(|&(at, _)| !hot(at)).collect::<Vec<_>>();
    assert!(!archived.is_empty(), "a commit lies in archived runs alone");

    let files = database.files();
    let complete = head.cut().basis.position();
    let driver = HostedDatabase::new(database, Arc::clone(&cell.memory));
    let place = rtdb_value::place::place_key_range(b"public").unwrap();
    for (at, key) in archived {
        for ranges in [vec![], vec![place.clone()]] {
            let request = AdapterChangesRequest {
                columns: Some(BTreeSet::new()), table: table.clone(), ranges, after: at - 1, through: Some(at),
                after_event: None, pinned_rows: Default::default(), scan_events: None, holds_nothing_at: None, scope: ReaderScope::Unrestricted,
            };
            let owner = async |cells| read_adapter_owner_changes(&head, &head, cells, &files, &request, complete, 0, &HeadTimes).await;
            let pages = [
                ("the adapter's changes", driver.adapter_changes(request.clone(), &CancellationToken::new()).await.unwrap()),
                ("an owner page", owner(None).await.unwrap()),
                ("an owner page of every cell", owner(Some(CellRange::ALL)).await.unwrap()),
            ];
            for (feed, page) in pages {
                let AdapterChanges::Touches { touches, through, markers, .. } = page else { panic!("{feed}: the window is retained") };
                assert_eq!((through, markers.len()), (at, 0), "{feed}");
                let [touch] = touches.as_slice() else { panic!("{feed}: one row changed: {touches:?}") };
                assert_eq!((touch.at, &touch.key), (at, &key), "{feed}");
                assert!(matches!(touch.change, AdapterChange::Put { .. }), "{feed}: {:?}", touch.change);
            }
        }
    }
}

/// A request whose guard presented an answer is told that it was applied also after that answer ended. The same guard under
/// a new key is refused, and nothing runs in either case.
#[tokio::test]
async fn a_repeat_is_answered_from_its_receipt_after_the_answer_of_its_guard_ended() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{query::{Answer, Shape}, submit::{Evidence, Guard, Refusal}};

    let clock = Arc::new(AtomicI64::new(100));
    let cell = HostedCell::new({
        let now = clock.clone();
        Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
    });
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = Arc::new(cell.writer(id, 1).await);
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    submit_typed!(&writer, epoch, 1, vec![notes_definition(), note_write(b"k", Some("read"))]);
    let driver = HostedDatabase::new(DatabaseHandle::open(writer.clone()), Arc::clone(&cell.memory));
    let (cancel, scope) = (CancellationToken::new(), ReaderScope::Unrestricted);
    let count = || driver.adapter_read(vec![notes_query(Shape::Count)], None, AdapterReadEvidence::None, &scope, &cancel, false);
    let tokens = driver.read_tokens();
    let (mut read, _) = count().await.unwrap();
    let record = read.recorded_answers[0].clone().unwrap();
    let held = read.hold_answer(&tokens, &record).await.unwrap();
    read.confirm_answers(&tokens).await.unwrap();

    let send = |retry| {
        let mut submit = typed_submit(writer.database_id(), retry, vec![note_write(b"written once", Some("effect"))]);
        submit.guards = vec![Guard::Answer { sealed: held.sealed.clone(), recipe: held.recipe.clone() }];
        let writer = Arc::clone(&writer);
        async move { writer.adapter_submit(epoch, [4; 32], submit, None, DecisionVisibility::unrestricted()).await.unwrap().0 }
    };
    clock.store(200, Ordering::SeqCst);
    let first = send(2).await;
    assert!(matches!(first.adapter, Some(Evidence::Applied { .. })) && !first.replayed);

    clock.store(300, Ordering::SeqCst);
    writer.raise_floor(first.basis.position()).await.unwrap();
    let repeat = send(2).await;
    assert!(repeat.replayed);
    assert_eq!((repeat.basis, repeat.system_time), (first.basis, first.system_time));
    assert!(matches!(repeat.adapter, Some(Evidence::Applied { .. })));
    let fresh = send(3).await;
    assert_eq!(fresh.adapter, Some(Evidence::Unrecorded(Refusal::InvalidReadWitness { guard: 0, answer_floor: None })));
    assert_eq!(count().await.unwrap().0.answers[0].answer, Answer::Count(2), "the write took effect once");
}

#[test]
fn a_reader_delayed_between_capture_and_hold_cannot_recreate_a_purged_answer() {
    use logkeeper_contract::effects::WallTime;
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_index::read_token::{AnswerReadToken, TokenPayload};
    use rtdb_typed::{query::Shape, submit::{Evidence, Refusal}};

    let runtime = DeterministicEffects::with_epoch(Seed(29), WallTime::from_secs(1_700_000_000).unwrap(), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let clock = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::simulated({
            let now = clock.clone();
            Arc::new(move || Timestamp(now.load(Ordering::SeqCst)))
        }, &effects, 64 << 20, None);
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Arc::new(cell.writer(id, 1).await);
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let receipt = submit_typed!(&writer, epoch, 1, vec![notes_definition(), note_write(b"k", Some("visible"))]);
        assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
        let driver = HostedDatabase::new(DatabaseHandle::open(writer.clone()), Arc::clone(&cell.memory));
        let cancel = CancellationToken::new();
        let scope = ReaderScope::Unrestricted;
        let capture = || driver.adapter_read(
            vec![notes_query(Shape::Count)], None, AdapterReadEvidence::None, &scope, &cancel, false,
        );
        let tokens = driver.read_tokens();
        let (mut first, _) = capture().await.unwrap();
        assert_eq!(first.answers[0].answer, rtdb_typed::query::Answer::Count(1));
        let record = first.recorded_answers[0].clone().unwrap();
        let sealed = first.hold_answer(&tokens, &record).await.unwrap();
        first.confirm_answers(&tokens).await.unwrap();
        let (mut late, _) = capture().await.unwrap();
        assert_eq!(late.cut, first.cut);
        let head = driver.adapter_witness_head().await.unwrap();
        let mut charge = cell.memory.reserve(0).unwrap();
        let (live, _) = tokens.open_held_answer_witness(
            &sealed.sealed, Some(&sealed.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.unwrap();
        assert_eq!(live.cut(), first.recorded_answers[0].as_ref().unwrap().witness().cut());

        // Stop after the collector has fenced producers but before it can
        // remove the body. The old capture cannot re-publish even identical bytes.
        let interrupted = AtomicI64::new(0);
        let failure = cell.purge_held_answers(id, |_| {
            interrupted.fetch_add(1, Ordering::SeqCst);
            Err(AnswerReadToken::invalid())
        }).await.unwrap_err();
        assert_eq!(interrupted.load(Ordering::SeqCst), 1);
        assert_eq!(failure.code, AnswerReadToken::invalid().code);
        let record = late.recorded_answers[0].clone().unwrap();
        // The interrupted walk left identical bytes. Comparison can succeed,
        // but the captured generation can no longer authorize delivery.
        late.hold_answer(&tokens, &record).await.unwrap();
        let refused = late.confirm_answers(&tokens).await.unwrap_err();
        assert_eq!(refused.code, AnswerReadToken::invalid().code);
        let (mut during, _) = capture().await.unwrap();
        assert_eq!(during.cut, first.cut);

        let judged = AtomicI64::new(0);
        cell.purge_held_answers(id, |body| {
            assert!(rtdb_typed::recorded_answer::RecordedAnswer::is_recorded_body(body));
            judged.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }).await.unwrap();
        assert_eq!(judged.load(Ordering::SeqCst), 1);
        let record = during.recorded_answers[0].clone().unwrap();
        let stale = during.hold_answer(&tokens, &record).await.unwrap_err();
        assert_eq!(stale.code, AnswerReadToken::invalid().code);
        let missing = tokens.open_held_answer_witness(
            &sealed.sealed, Some(&sealed.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.err().expect("a late producer must not repopulate the retired answer");
        assert_eq!(missing.code, AnswerReadToken::invalid().code);

        let (mut fresh, _) = capture().await.unwrap();
        assert_eq!(fresh.cut, first.cut);
        let record = fresh.recorded_answers[0].clone().unwrap();
        let replacement = fresh.hold_answer(&tokens, &record).await.unwrap();
        fresh.confirm_answers(&tokens).await.unwrap();
        cell.purge_held_answers(id, |_| {
            judged.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }).await.unwrap();
        assert_eq!(judged.load(Ordering::SeqCst), 2);

        clock.store(200, Ordering::SeqCst);
        let removed = submit_typed!(&writer, epoch, 2, vec![note_write(b"k", None)]);
        assert!(matches!(removed.adapter, Some(Evidence::Applied { .. })));
        assert_eq!(capture().await.unwrap().0.answers[0].answer, rtdb_typed::query::Answer::Count(0));
        writer.flush().await.unwrap();
        clock.store(300, Ordering::SeqCst);
        writer.restore_to(receipt.system_time).await.unwrap();
        let (mut restored, _) = capture().await.unwrap();
        assert_eq!(restored.answers[0].answer, first.answers[0].answer);
        assert!(restored.cut.basis.position() > removed.basis.position());
        let undone = driver.adapter_read(vec![notes_query(Shape::Count)], Some(removed.basis.position()),
            AdapterReadEvidence::None, &scope, &cancel, false).await.err().expect("restore undid the removal");
        assert_eq!(undone.code.name, rtdb_value::error::CUT_UNDONE);
        let record = fresh.recorded_answers[0].clone().unwrap();
        let stale = fresh.hold_answer(&tokens, &record).await.unwrap_err();
        assert_eq!(stale.code, AnswerReadToken::invalid().code);
        let missing = tokens.open_held_answer_witness(
            &replacement.sealed, Some(&replacement.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.err().expect("restore resurrected a purged witness");
        assert_eq!(missing.code, AnswerReadToken::invalid().code);
        let record = restored.recorded_answers[0].clone().unwrap();
        let current = restored.hold_answer(&tokens, &record).await.unwrap();
        restored.confirm_answers(&tokens).await.unwrap();
        let current_head = driver.adapter_witness_head().await.unwrap();
        assert_eq!(current_head.cut().system_time, receipt.system_time, "a witness is judged at the time that the restore went back to");
        let (opened, _) = tokens.open_held_answer_witness(
            &current.sealed, Some(&current.recipe), &current_head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.unwrap();
        assert_eq!(opened.cut(), restored.recorded_answers[0].as_ref().unwrap().witness().cut());

        // History.RestoreLink keeps the first hole even when a later cap
        // lies above it. Delay the collector until the replacement serves.
        let first_marker = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
        clock.store(400, Ordering::SeqCst);
        let cap = submit_typed!(&writer, epoch, 3, vec![note_write(b"k", Some("changed"))]);
        assert!(matches!(cap.adapter, Some(Evidence::Applied { .. })));
        clock.store(500, Ordering::SeqCst);
        let second = submit_typed!(&writer, epoch, 4, vec![note_write(b"k", None)]);
        assert!(matches!(second.adapter, Some(Evidence::Applied { .. })));
        writer.flush().await.unwrap();
        clock.store(600, Ordering::SeqCst);
        writer.restore_to(cap.system_time).await.unwrap();
        let second_marker = writer.applied_head().await.unwrap().meta.restores().last().unwrap().at;
        assert!(first_marker < cap.basis.position() && cap.basis.position() < second.basis.position());
        writer.flush().await.unwrap();
        drop((driver, writer));
        cell.past_lease();
        clock.store(700, Ordering::SeqCst);
        let successor = Arc::new(cell.writer(id, 2).await);
        assert_ne!(successor.adapter_writer().await.unwrap().epoch, epoch);
        let head = successor.applied_head().await.unwrap();
        let last = head.meta.restores().last().unwrap();
        assert_eq!((last.at, last.previous_marker), (second_marker, Some(first_marker)));
        let successor_epoch = successor.adapter_writer().await.unwrap().epoch;
        let reader = HostedDatabase::new(DatabaseHandle::open(successor), cell.memory.clone());
        let read = |at| reader.adapter_read(
            vec![notes_query(Shape::Count)], at, AdapterReadEvidence::None, &scope, &cancel, false,
        );
        for (position, marker) in [(removed.basis.position(), first_marker), (second.basis.position(), second_marker)] {
            let error = read(Some(position)).await.err().expect("replacement exposed an undone count");
            assert_eq!(error.code.name, rtdb_value::error::CUT_UNDONE);
            assert_eq!(error.context["restored-marker"], marker);
        }
        for position in [receipt.basis.position(), cap.basis.position()] {
            let (surviving, _) = read(Some(position)).await.unwrap();
            assert_eq!(surviving.cut.basis.position(), position);
            assert_eq!(surviving.answers[0].answer, first.answers[0].answer);
        }

        let (mut delayed, _) = read(None).await.unwrap();
        let replacement_tokens = reader.read_tokens();
        // Keep the original question and incarnation fixed across disposal.
        let (before, _) = replacement_tokens.open_held_answer_witness(
            &current.sealed, Some(&current.recipe), &current_head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.unwrap();
        assert_eq!(before.cut(), opened.cut());
        cell.purge_held_answers(id, |_| {
            judged.fetch_add(1, Ordering::SeqCst);
            Ok(true)
        }).await.unwrap();
        assert_eq!(judged.load(Ordering::SeqCst), 3);
        let record = delayed.recorded_answers[0].clone().unwrap();
        let stale = delayed.hold_answer(&replacement_tokens, &record).await.unwrap_err();
        assert_eq!(stale.code, AnswerReadToken::invalid().code);
        let missing = replacement_tokens.open_held_answer_witness(
            &current.sealed, Some(&current.recipe), &current_head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.err().expect("pre-replacement witness survived purge");
        assert_eq!(missing.code, AnswerReadToken::invalid().code);
        let validate = |retry, guard| {
            let mut request = typed_submit(reader.database_id(), retry, Vec::new());
            request.guards.push(guard);
            reader.adapter_submit(successor_epoch, [4; 32], request, None,
                DecisionVisibility::unrestricted(), &cancel)
        };
        let (retired, _) = validate(5, current.guard()).await.unwrap();
        assert!(matches!(retired.adapter, Some(Evidence::Unrecorded(Refusal::InvalidReadWitness { guard: 0, .. }))));
        let (mut fresh, _) = read(None).await.unwrap();
        assert_eq!(fresh.cut, delayed.cut);
        assert_eq!(fresh.answers[0].answer, restored.answers[0].answer);
        let record = fresh.recorded_answers[0].clone().unwrap();
        let held = fresh.hold_answer(&replacement_tokens, &record).await.unwrap();
        fresh.confirm_answers(&replacement_tokens).await.unwrap();
        let (accepted, _) = validate(6, held.clone().guard()).await.unwrap();
        assert!(matches!(accepted.adapter, Some(Evidence::Validated { .. })));
        let head = reader.adapter_witness_head().await.unwrap();
        let (reopened, _) = replacement_tokens.open_held_answer_witness(
            &held.sealed, Some(&held.recipe), &head, &scope, Arc::get_mut(&mut charge).unwrap(),
        ).await.unwrap();
        assert_eq!(reopened.cut(), fresh.recorded_answers[0].as_ref().unwrap().witness().cut());
    });
}

#[test]
fn ordered_series_edits_survive_takeover_and_restore_the_exact_predecessor() {
    use logkeeper_contract::effects::WallTime;
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_typed::{
        filter::ValidSelect,
        instant::{Edit, Op, Sample},
        model::{ColumnDef, ColumnType, Value as Field},
        query::Shape,
        read::AdapterOrigin,
        submit::{Evidence, Mutation},
    };

    let runtime = DeterministicEffects::with_epoch(Seed(2901), WallTime::from_secs(1_700_000_000).unwrap(), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let clock = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::simulated({
            let clock = Arc::clone(&clock);
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        }, &effects, 64 << 20, None);
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Arc::new(cell.writer(id, 1).await);
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
        def.valid_mode = rtdb_typed::model::ValidMode::Instant;
        def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).collect();
        let define = submit_typed!(&writer, epoch, 1, vec![Mutation::Define(def)]);
        assert!(matches!(define.adapter, Some(Evidence::Applied { .. })));
        let edit = |op| Edit {
            table: notes(), place: b"public".to_vec(), series_id: b"tick".to_vec(),
            key_payload: b"tick".to_vec(), label: b"public".to_vec(), op,
        };
        let put = |at_micros, byte| edit(Op::Put(Sample {
            at_micros, value: vec![byte], label: b"public".to_vec(), units: BTreeSet::new(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }));
        let mutations = |edits: Vec<Edit>| edits.into_iter().map(Mutation::InstantSeries).collect::<Vec<_>>();
        let mut query = notes_query(Shape::InstantSeries {
            ids: [b"tick".to_vec()].into(), prefix: None, limit: 8, after: None,
        });
        query.predicate.valid = ValidSelect::Present(15);
        clock.store(200, Ordering::SeqCst);
        let cap = submit_typed!(&writer, epoch, 2, mutations(vec![put(10, 1), put(20, 2)]));
        assert!(matches!(cap.adapter, Some(Evidence::Applied { .. })));
        writer.flush().await.unwrap();
        let driver = HostedDatabase::new(DatabaseHandle::open(writer.clone()), cell.memory.clone());
        let cancel = CancellationToken::new();
        let scope = ReaderScope::Unrestricted;
        let projection = |page: &rtdb_database::feeds::AdapterRows| {
            let (rows, resume) = answered_rows(page);
            assert!(resume.is_none());
            rows.into_iter().map(|(row, origin)| {
                let Field::Binary(value) = &row.columns["value"] else { panic!("series value") };
                (row.valid.from, value.clone(), origin)
            }).collect::<Vec<_>>()
        };
        let original = AdapterOrigin::Committed { database: None, position: cap.basis.position() };
        let expected = vec![(10, vec![1], original), (20, vec![2], original)];
        let (before, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        assert_eq!(projection(&before), expected);

        // A span removes the just-staged point but excludes its upper end.
        // Reversing the point deletion and replacement would expose 10 instead of 14.
        // The all-time control also detects a surviving 12 hidden by that winner.
        let edits = vec![put(12, 3), edit(Op::Span { from: 11, to: Some(20) }),
                         put(14, 4), edit(Op::Point(14)), put(14, 5)];
        let mut staged = query.clone();
        staged.staged.instant_series = edits.clone();
        let (preview, _) = driver.adapter_read(vec![staged], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        assert_eq!(projection(&preview), vec![(14, vec![5], AdapterOrigin::Staged), (20, vec![2], original)]);
        drop((preview, before, driver));

        clock.store(300, Ordering::SeqCst);
        let decision = submit_typed!(&writer, epoch, 3, mutations(edits.clone()));
        assert!(matches!(&decision.adapter, Some(Evidence::Applied { .. })));
        assert!(decision.basis.position() > cap.basis.position());
        drop(writer);
        cell.past_lease();
        clock.store(400, Ordering::SeqCst);
        let successor = Arc::new(cell.writer(id, 2).await);
        let next = successor.adapter_writer().await.unwrap().epoch;
        assert_ne!(epoch, next);
        let reader = HostedDatabase::new(DatabaseHandle::open(successor.clone()), cell.memory.clone());
        let read = |at| reader.adapter_read(vec![query.clone()], at, AdapterReadEvidence::None, &scope, &cancel, false);
        let (recovered, _) = read(None).await.unwrap();
        let applied = AdapterOrigin::Committed { database: None, position: decision.basis.position() };
        assert_eq!(projection(&recovered), vec![(14, vec![5], applied), (20, vec![2], original)]);
        let mut all = query.clone();
        all.predicate.valid = ValidSelect::All;
        let (timeline, _) = reader.adapter_read(vec![all.clone()], None, AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
        assert_eq!(projection(&timeline), vec![(10, vec![1], original), (14, vec![5], applied), (20, vec![2], original)]);
        // Re-seek between the flushed starts and the recovered edit. Pin
        // every page to the decision even when takeover advanced the head.
        successor.flush().await.unwrap();
        let (full, _) = answered_rows(&timeline);
        let mut paged = Vec::new();
        let Shape::InstantSeries { limit, .. } = &mut all.shape else { unreachable!() };
        *limit = 1;
        for index in 0..full.len() {
            let (page, _) = reader.adapter_read(vec![all.clone()], Some(decision.basis.position()),
                AdapterReadEvidence::None, &scope, &cancel, false).await.unwrap();
            assert_eq!(page.cut.basis.position(), decision.basis.position());
            let (rows, resume) = answered_rows(&page);
            assert_eq!(rows.len(), 1);
            assert_eq!(resume.is_some(), index + 1 < full.len());
            paged.extend(rows);
            let Shape::InstantSeries { after, .. } = &mut all.shape else { unreachable!() };
            *after = resume;
        }
        assert_eq!(paged, full);
        assert_eq!(projection(&read(Some(cap.basis.position())).await.unwrap().0), expected);
        let replay = submit_typed!(&successor, next, 3, mutations(edits.clone()));
        assert_eq!((replay.basis, replay.adapter), (decision.basis, decision.adapter));
        successor.flush().await.unwrap();
        clock.store(500, Ordering::SeqCst);
        successor.restore_to(cap.system_time).await.unwrap();
        let refused = read(Some(decision.basis.position())).await.err().expect("interior cut was undone");
        assert_eq!(refused.code.name, rtdb_value::error::CUT_UNDONE);
        assert_eq!(projection(&read(None).await.unwrap().0), expected);

        // Compact only through the surviving cap. Advancing through the
        // undone decision would allow retention to mask a broken restore.
        let raised = successor.raise_floor(cap.basis.position()).await.unwrap();
        assert_eq!(raised.raised_to, cap.basis.position());
        clock.store(600, Ordering::SeqCst);
        let fresh = submit_typed!(&successor, next, 4, mutations(edits.clone()));
        assert!(matches!(&fresh.adapter, Some(Evidence::Applied { .. })));
        assert!(fresh.basis.position() > decision.basis.position());
        successor.flush().await.unwrap();
        drop((reader, successor));
        cell.past_lease();
        clock.store(700, Ordering::SeqCst);
        let reopened = Arc::new(cell.writer(id, 3).await);
        let latest = reopened.adapter_writer().await.unwrap().epoch;
        assert_ne!(latest, next);
        let driver = HostedDatabase::new(DatabaseHandle::open(reopened.clone()), cell.memory.clone());
        let read = |at| driver.adapter_read(vec![query.clone()], at, AdapterReadEvidence::None, &scope, &cancel, false);
        let head = reopened.applied_head().await.unwrap();
        assert_eq!(head.meta.raised_floor().unwrap().position, cap.basis.position());
        let marker = head.meta.restores().last().unwrap();
        assert_eq!(marker.previous_marker, None);
        assert!(decision.basis.position() < marker.at && marker.at < fresh.basis.position());
        let origin = AdapterOrigin::Committed { database: None, position: fresh.basis.position() };
        assert_eq!(projection(&read(None).await.unwrap().0), vec![(14, vec![5], origin), (20, vec![2], original)]);
        assert_eq!(projection(&read(Some(cap.basis.position())).await.unwrap().0), expected);
        let undone = read(Some(decision.basis.position())).await.err().expect("equal edits revived an undone revision");
        assert_eq!(undone.code.name, rtdb_value::error::CUT_UNDONE);
        assert_eq!(undone.context["restored-marker"], marker.at);
        let replay = submit_typed!(&reopened, latest, 4, mutations(edits));
        assert_eq!((replay.basis, replay.adapter), (fresh.basis, fresh.adapter));
    });
}

#[tokio::test]
async fn all_place_series_answer_needs_a_writer_and_conflicts_on_the_first_new_place() {
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_typed::{
        filter::ValidSelect,
        instant::{Edit, Op, Sample},
        model::{ColumnDef, ColumnType},
        query::Shape,
        recorded_answer::RecordedAnswer,
        submit::{Evidence, Mutation, Refusal},
    };
    use rtdb_value::labels::ReaderScope;

    let clock = AtomicI64::new(100);
    let cell = HostedCell::new(Arc::new(move || Timestamp(clock.fetch_add(1, Ordering::SeqCst))));
    let id = Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let epoch = writer.adapter_writer().await.unwrap().epoch;
    let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
    def.valid_mode = rtdb_typed::model::ValidMode::Instant;
    def.columns = ["value", "label"].into_iter().map(|name| ColumnDef {
        name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
    }).collect();
    let defined = submit_typed!(&writer, epoch, 1, vec![Mutation::Define(def)]);
    assert!(matches!(defined.adapter, Some(Evidence::Applied { .. })));
    let driver = HostedDatabase::new(DatabaseHandle::open(Arc::new(writer)), cell.memory.clone());
    let cancel = CancellationToken::new();
    let mut query = notes_query(Shape::InstantSeries {
        ids: [b"tick".to_vec()].into(), prefix: None, limit: 1, after: None,
    });
    query.predicate.places.clear();
    query.predicate.valid = ValidSelect::At(10);
    assert!(!RecordedAnswer::can_record(&rtdb_typed::query::Query { shape: Shape::Count, ..query.clone() }));
    let (mut page, _) = driver.adapter_read(vec![query], None, AdapterReadEvidence::None,
        &ReaderScope::Unrestricted, &cancel, false).await.unwrap();
    let record = page.recorded_answers[0].clone().unwrap();
    let held = page.hold_answer(&driver.read_tokens(), &record).await.unwrap();
    let check = |retry, is_writer_bound| {
        let mut submit = typed_submit(driver.database_id(), retry, Vec::new());
        submit.guards.push(held.clone().guard());
        driver.adapter_submit_ordered(epoch, [4; 32], submit, None,
            DecisionVisibility::unrestricted(), Default::default(), None,
            rtdb_tx::adapter::AdapterSubmitOptions { is_writer_bound, ..Default::default() },
            Default::default(), None, None, None, &cancel)
    };
    let (unbound, _) = check(2, false).await.unwrap();
    assert!(matches!(unbound.adapter, Some(Evidence::Unrecorded(Refusal::InvalidReadWitness { guard: 0, .. }))));
    let (same, _) = check(3, true).await.unwrap();
    assert!(matches!(same.adapter, Some(Evidence::Validated { .. })));
    let gap = Mutation::InstantSeries(Edit {
        table: notes(), place: b"new".to_vec(), series_id: b"tick".to_vec(), key_payload: b"tick".to_vec(),
        label: b"new".to_vec(), op: Op::Span { from: 0, to: Some(11) },
    });
    let (removed, _) = driver.adapter_submit(epoch, [4; 32], typed_submit(driver.database_id(), 4, vec![gap.clone()]),
        None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    assert!(matches!(removed.adapter, Some(Evidence::Applied { .. })));
    let (vacant, _) = check(5, true).await.unwrap();
    assert!(matches!(vacant.adapter, Some(Evidence::Validated { .. })));
    let put = Mutation::InstantSeries(Edit {
        table: notes(), place: b"new".to_vec(), series_id: b"tick".to_vec(), key_payload: b"tick".to_vec(),
        label: b"new".to_vec(), op: Op::Put(Sample {
            at_micros: 10, value: vec![1], label: b"new".to_vec(), units: BTreeSet::new(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }),
    });
    let (written, _) = driver.adapter_submit(epoch, [4; 32], typed_submit(driver.database_id(), 6, vec![put]),
        None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    assert!(matches!(written.adapter, Some(Evidence::Applied { .. })));
    let (changed, _) = check(7, true).await.unwrap();
    assert!(matches!(changed.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }))));
    let (restored, _) = driver.adapter_submit(epoch, [4; 32], typed_submit(driver.database_id(), 8, vec![gap]),
        None, DecisionVisibility::unrestricted(), &cancel).await.unwrap();
    assert!(matches!(restored.adapter, Some(Evidence::Applied { .. })));
    let (transient, _) = check(9, true).await.unwrap();
    assert!(matches!(transient.adapter,
        Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, competitor: Some(at) }))
            if at == written.basis.position()));
}

#[test]
fn an_empty_series_page_after_retraction_cannot_replace_its_earlier_witness() {
    use logkeeper_contract::effects::WallTime;
    use rtdb_database::feeds::AdapterReadEvidence;
    use rtdb_effects::deterministic::{DeterministicEffects, FaultPlan, Seed};
    use rtdb_typed::{
        filter::ValidSelect,
        instant::{Edit, Op, Sample},
        model::{ColumnDef, ColumnType, ValidTime},
        query::{Answer, Shape},
        submit::{Evidence, Mutation, Refusal},
    };
    use rtdb_typed_memory::memory::MemoryDatabase;
    use rtdb_value::labels::{LabelScope, Visibility};

    let runtime = DeterministicEffects::with_epoch(Seed(2902), WallTime::from_secs(1_700_000_000).unwrap(), FaultPlan::empty()).unwrap();
    let effects = runtime.effects();
    runtime.block_on(async move {
        let clock = Arc::new(AtomicI64::new(100));
        let cell = HostedCell::simulated({
            let clock = clock.clone();
            Arc::new(move || Timestamp(clock.load(Ordering::SeqCst)))
        }, &effects, 64 << 20, None);
        let id = Uuid::from_u128(1);
        cell.create(id).await;
        let writer = Arc::new(cell.writer(id, 1).await);
        let epoch = writer.adapter_writer().await.unwrap().epoch;
        let driver = HostedDatabase::new(DatabaseHandle::open(writer.clone()), cell.memory.clone());
        let mut memory = MemoryDatabase::create(*id.as_bytes(), [7; 32]);
        let authority = DecisionVisibility::unrestricted();
        let cancel = CancellationToken::new();
        let Mutation::Define(mut def) = notes_definition() else { unreachable!() };
        def.valid_mode = rtdb_typed::model::ValidMode::Instant;
        def.columns = ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into();
        let edit = |label, op| Edit {
            table: notes(), place: b"public".to_vec(), series_id: b"tick".to_vec(),
            key_payload: b"tick".to_vec(), label: vec![label], op,
        };
        let put = |at_micros, label| edit(label, Op::Put(Sample {
            at_micros, value: vec![label], label: vec![label], units: BTreeSet::new(),
            expires_micros: None, accepted_micros: None, expires_after_micros: None,
        }));
        let mut range = notes_query(Shape::InstantSeries {
            ids: [b"tick".to_vec()].into(), prefix: None, limit: 8, after: None,
        });
        range.predicate.valid = ValidSelect::Overlaps(ValidTime { from: 12, to: Some(15) });
        let mut guards = Vec::new();
        let public = ReaderScope::scoped(LabelScope { read: [vec![1]].into(), ..Default::default() });
        let all = ReaderScope::Unrestricted;
        for (retry, ops, starts) in [
            (1, vec![Mutation::DefineGoverned { def, visibility: Visibility { column: "label".into() } }], vec![]),
            (2, vec![Mutation::InstantSeries(put(10, 1)), Mutation::InstantSeries(put(15, 2))], vec![]),
            (3, vec![Mutation::InstantSeries(put(12, 1))], vec![12]),
            (4, vec![Mutation::InstantSeries(edit(1, Op::Point(12)))], vec![]),
        ] {
            clock.store(i64::from(retry) * 100, Ordering::SeqCst);
            let request = typed_submit(*id.as_bytes(), retry, ops);
            let receipt = writer.adapter_submit(epoch, [4; 32], request.clone(), None, authority.clone()).await.unwrap().0;
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
            assert!(matches!(memory.submit(&request, [4; 32], &authority, receipt.system_time).unwrap(), Evidence::Applied { .. }));
            if retry == 2 { writer.flush().await.unwrap(); }

            let mut at = range.clone();
            at.predicate.valid = ValidSelect::At(15);
            let mut staged = at.clone();
            staged.staged.instant_series = vec![put(14, 1), edit(1, Op::Point(14)), put(13, 1)];
            let visible = if retry == 1 { vec![] } else if retry == 3 { vec![12] } else { vec![10] };
            for (query, scope, expected) in [
                (&range, &all, starts),
                (&at, &public, visible),
                (&at, &all, if retry == 1 { vec![] } else { vec![15] }),
                (&staged, &public, vec![13]),
            ] {
                let (mut native, _) = driver.adapter_read(vec![query.clone()], None, AdapterReadEvidence::None, scope, &cancel, false).await.unwrap();
                let embedded = memory.read(std::slice::from_ref(query), None, scope, 1 << 20, receipt.system_time, None).await.unwrap();
                let (rows, resume) = answered_rows(&native);
                let Answer::Rows { rows: peer, resume: None } = &embedded.result.answers[0].answer else { panic!() };
                assert!(resume.is_none());
                assert_eq!(rows.iter().map(|(row, _)| row.valid.from).collect::<Vec<_>>(), expected);
                assert!(rows.iter().map(|(row, _)| row).eq(peer.iter().map(|(row, _)| row)));
                if query == &range && matches!(retry, 2 | 4) {
                    let record = native.recorded_answers[0].clone().unwrap();
                    let held = native.hold_answer(&driver.read_tokens(), &record).await.unwrap();
                    guards.push((held.guard(), embedded.recorded_answers[0].clone().unwrap().guard()));
                }
            }
        }
        assert_eq!(guards.len(), 2);
        for (retry, (native, embedded)) in [5u8, 6].into_iter().zip(guards) {
            let time = i64::from(retry) * 100;
            clock.store(time, Ordering::SeqCst);
            let mut request = typed_submit(*id.as_bytes(), retry, vec![]);
            request.guards.push(native);
            let receipt = writer.adapter_submit(epoch, [4; 32], request.clone(), None, authority.clone()).await.unwrap().0;
            request.guards[0] = embedded;
            let peer = memory.submit(&request, [4; 32], &authority, Timestamp(time));
            if retry == 5 {
                assert!(matches!(receipt.adapter, Some(Evidence::Unrecorded(Refusal::AssertFailed { guard: 0, .. }))));
                assert!(matches!(peer, Err(Refusal::AssertFailed { guard: 0, .. })));
            } else {
                assert!(matches!(receipt.adapter, Some(Evidence::Validated { .. })));
                assert!(matches!(peer, Ok(Evidence::Validated { .. })));
            }
        }

        // Equal-time replacement changes only the unrestricted winner.
        // Deleting that winner must expose 10, never the flushed version of 15.
        let mut at = range.clone();
        at.predicate.valid = ValidSelect::At(15);
        let mut replacement = put(15, 2);
        let Op::Put(row) = &mut replacement.op else { unreachable!() };
        row.value = vec![9];
        for (retry, change, winner, value) in [
            (7, replacement, 15, 9),
            (8, edit(2, Op::Point(15)), 10, 1),
            (9, put(15, 2), 15, 2),
        ] {
            clock.store(i64::from(retry) * 100, Ordering::SeqCst);
            let request = typed_submit(*id.as_bytes(), retry, vec![Mutation::InstantSeries(change)]);
            let receipt = writer.adapter_submit(epoch, [4; 32], request.clone(), None, authority.clone()).await.unwrap().0;
            assert!(matches!(receipt.adapter, Some(Evidence::Applied { .. })));
            assert!(matches!(memory.submit(&request, [4; 32], &authority, receipt.system_time).unwrap(), Evidence::Applied { .. }));
            writer.flush().await.unwrap();
            for (scope, start, byte) in [(&public, 10, 1), (&all, winner, value)] {
                let (native, _) = driver.adapter_read(vec![at.clone()], None, AdapterReadEvidence::None, scope, &cancel, false).await.unwrap();
                let embedded = memory.read(std::slice::from_ref(&at), None, scope, 1 << 20, receipt.system_time, None).await.unwrap();
                let (rows, resume) = answered_rows(&native);
                let [(row, _)] = rows.as_slice() else { panic!("expected one visible predecessor") };
                assert!(resume.is_none());
                assert_eq!(row.valid.from, start);
                assert_eq!(row.columns["value"], rtdb_typed::model::Value::Binary(vec![byte]));
                let Answer::Rows { rows: peer, resume: None } = &embedded.result.answers[0].answer else { panic!() };
                assert_eq!(peer.len(), 1);
                assert_eq!(row, &peer[0].0);
            }
        }
    });
}
