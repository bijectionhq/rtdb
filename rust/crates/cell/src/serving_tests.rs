use std::{collections::BTreeSet, sync::Arc};

use rtdb_database::{
    AttachmentHealth, DatabaseHandle, read_capture, read_selector::ReadSelector, retained_batches::read_applied_batches,
};
use rtdb_value::timestamp::Timestamp;
use rtdb_writer::Role;

mod replica;

#[tokio::test]
async fn the_placed_handle_reports_the_writer_epoch_and_confirmed_basis() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| rtdb_value::timestamp::Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let writer = cell.writer(id, 1).await;
    let expected_stream = u128::from_be_bytes(writer.database_id());
    let expected_epoch = match writer.status().role {
        Role::Writer(epoch) => epoch.0,
        Role::Follower => panic!("test writer was opened as a follower"),
    };
    let expected_cut = writer.confirm_read().await.unwrap();
    let buffers = writer.buffers();
    let handle = DatabaseHandle::open(std::sync::Arc::new(writer));
    let files = handle.files();
    assert!(Arc::ptr_eq(files.engine_files(), &buffers));
    assert_eq!(handle.local_writer_epoch().await, Some(expected_epoch));
    assert_eq!(handle.written_stream().await, Some(expected_stream));
    assert!(matches!(handle.status(), AttachmentHealth::Writing { writer_epoch, .. } if writer_epoch == expected_epoch));
    let confirmed = handle.linearizable_head().await.unwrap();
    assert_eq!(confirmed.cut().basis.database_id(), *id.as_bytes());
    let read = read_capture::admit(&confirmed, &files, ReadSelector::latest()).await.unwrap();
    let latest = read.cut();
    assert_eq!(latest.basis.database_id(), *id.as_bytes());
    assert_eq!(latest.basis.position(), expected_cut.position().0);
    assert!(latest.basis > confirmed.cut().basis);
    assert_eq!(latest.recorded_time, None);
    assert_eq!(read.open_read(&[]).await.unwrap().tx_basis(), None);
}

#[tokio::test]
async fn an_applied_batch_read_stops_at_its_captured_head() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let database = DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await));
    let head = database.current_head().await.unwrap();
    let after = head.cut().basis.position();
    let files = database.files();
    let batches = read_applied_batches(&head, &files, &cell.memory, &BTreeSet::new(), after, u64::MAX).await.unwrap();
    assert!(batches.is_empty());
}

#[tokio::test]
async fn client_receipt_status_reads_only_its_tagged_key_within_the_database_read_memory() {
    use rtdb_tx::{
        ledger::{LedgerKey, PrincipalKey, ReceiptStatus, RetryKey},
        transact::{Cell, Effects, Row, RowEffect},
        transaction_api::settlement::Outcome,
    };
    use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value};

    let cell = crate::test_support::hosted_cell::HostedCell::new(std::sync::Arc::new(|| Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let handle = DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await));
    let client = RetryKey::client(vec![1; 16]).unwrap();
    let key = client.ledger_bytes();
    let not_after = Timestamp(10 + 60_000_000);
    let settled = handle.transact(rtdb_tx::transact::GuardedWrite {
        key: key.clone(),
        require: vec![],
        window: rtdb_tx::transact::Window { not_before: None, before: None, not_after: Some(not_after) },
        requires: vec![],
        guards: vec![],
        then: Effects::rows(vec![RowEffect::Put {
            table: TableRef::new("public", "receipts_fixture"),
            rows: vec![Row {
                id: EntityId::Integer(1),
                valid: None,
                cells: StructFields::from([("number".into(), Cell::Value(Value::I64(1)))]),
            }],
            if_absent: false,
        }]),
        otherwise: Effects::default(),
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
    }.into()).await.unwrap();
    assert!(matches!(settled.outcome, Outcome::Then));
    let stored = handle.tx_status(&key).await.unwrap();
    assert_eq!(stored.basis, settled.basis);
    assert_eq!(stored.key, key);

    let ledger_key = LedgerKey::new(PrincipalKey::ANONYMOUS, client);
    let live = handle.receipt_status(&ledger_key, Timestamp(10)).await.unwrap();
    assert!(matches!(live.status, ReceiptStatus::Decided(ref r) if r.basis == settled.basis && r.replayed));
    let expired = handle.receipt_status(&ledger_key, not_after).await.unwrap();
    assert_eq!(expired.status, ReceiptStatus::NotDecided);
    let other_client = LedgerKey::new(PrincipalKey::ANONYMOUS, RetryKey::client(key).unwrap());
    assert_eq!(handle.receipt_status(&other_client, Timestamp(10)).await.unwrap().status, ReceiptStatus::NotDecided);
    let session_key = LedgerKey::new(PrincipalKey::ANONYMOUS, RetryKey::session([1; 16]));
    assert_eq!(handle.receipt_status(&session_key, Timestamp(10)).await.unwrap().status, ReceiptStatus::NotDecided);

    let files = handle.files();
    let memory = files.engine_files().read_memory();
    let _full = memory.reserve(memory.available_bytes()).unwrap();
    let error = handle.receipt_status(&ledger_key, Timestamp(10)).await.unwrap_err();
    assert_eq!(error.kind, rtdb_value::error::Kind::Busy(rtdb_value::error::BusyKind::ResourceExhausted));
}
