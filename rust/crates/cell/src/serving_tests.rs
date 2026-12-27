use std::{collections::BTreeSet, sync::Arc};

use rtdb_database::{AttachmentHealth, DatabaseHandle};
use rtdb_adapter_feeds::{read_capture, retained_batches::read_applied_batches};
use rtdb_history::attachment::read_selector::ReadSelector;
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
    let read = read_capture::admit(&handle.admit_replica_read(&confirmed, None).await.unwrap().mask(&confirmed), &files, ReadSelector::latest()).await.unwrap();
    let latest = read.cut();
    assert_eq!(latest.basis.database_id(), *id.as_bytes());
    assert_eq!(latest.basis.position(), expected_cut.0);
    assert_eq!(latest.basis.order(confirmed.cut().basis), Some(std::cmp::Ordering::Greater));
    assert_eq!(latest.recorded_time, None);
    assert_eq!(read.open_read(&[]).await.unwrap().tx_basis(), None);
}

#[tokio::test]
async fn an_applied_batch_read_stops_at_its_captured_head() {
    let cell = crate::test_support::hosted_cell::HostedCell::new(Arc::new(|| Timestamp(10)));
    let id = uuid::Uuid::from_u128(1);
    cell.create(id).await;
    let database = DatabaseHandle::open(std::sync::Arc::new(cell.writer(id, 1).await));
    let applied = database.applied_head().await.unwrap();
    let head = database.admit_replica_read(&applied, None).await.unwrap().mask(&applied);
    let after = head.cut().basis.position();
    let files = database.files();
    let batches = read_applied_batches(&head, &files, &cell.memory, &BTreeSet::new(), after, u64::MAX).await.unwrap();
    assert!(batches.is_empty());
}
