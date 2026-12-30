use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_storage_encoding::{id::{EntityId, TableRef}, ordered::StructFields, value::Value};

use futures::StreamExt;
use rtdb_dr_export::image_export::{ExportCut, ExportedHistory};
use rtdb_fold_persisted::durable_roots::ColdRoot;
use rtdb_storage_encoding::coord::{Cut, Lsn, WriterEpoch};
use rtdb_value::{error::Result, timestamp::Timestamp};
use crate::test_support::{Cell, DATABASE};

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, anchor: Default::default(),
        key: rtdb_domain::retry_identity::RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
        require: vec![],
        window: Window::default(),
        guards: vec![],
        then: Effects::from(RowEffect::Put {
            table: TableRef::new("public", "docs"),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        }),
        otherwise: Effects::default(),
        requires: vec![],
    }
}

/// The writer epoch the committed record at `at` carries, read back from the keepers.
async fn epoch_at(cell: &Cell, at: Lsn) -> WriterEpoch {
    cell.logs.frame(DATABASE, at).await.unwrap().unwrap().epoch
}

async fn export(cell: &Cell, at: ExportCut) -> Result<ExportedHistory> {
    let log = cell.observer_log();
    exporter(&cell.storage).export_image(log.as_ref(), DATABASE, at).await
}

#[tokio::test]
async fn an_export_refuses_a_cut_the_keepers_have_not_committed() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tail = writer.apply_transaction(&put(2, 2, "tail")).await.unwrap();
    let committed = cell.committed(DATABASE).await;

    let writer_epoch = epoch_at(&cell, committed).await;
    let above = ExportCut { position: Lsn(committed.0 + 1), recorded_time: tail.system_time, writer_epoch };
    let refused = export(&cell, above).await.err().expect("an uncommitted cut is refused");
    assert_eq!(refused.code, rtdb_dr_export::errors::RECOVERY_UNCOMMITTED);

    let wrong_time = ExportCut { position: committed, recorded_time: Timestamp(tail.system_time.0 + 1), writer_epoch };
    let refused = export(&cell, wrong_time).await.err().expect("a cut recorded at another time is refused");
    assert_eq!(refused.code, rtdb_dr_export::errors::RECOVERY_CUT_UNREACHABLE);
}

#[tokio::test]
async fn an_export_below_the_first_root_is_refused_until_the_database_flushes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "unflushed")).await.unwrap();
    let position = cell.committed(DATABASE).await;
    let at = ExportCut { position, recorded_time: first.system_time, writer_epoch: epoch_at(&cell, position).await };
    let refused = export(&cell, at).await.err().expect("a cut with no root of its own is refused");
    assert_eq!(refused.code, rtdb_dr_export::errors::RECOVERY_UNROOTED);
}

#[tokio::test]
async fn an_export_at_a_cut_is_what_a_reader_at_that_cut_sees() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tail = writer.apply_transaction(&put(2, 2, "tail")).await.unwrap();
    let position = cell.committed(DATABASE).await;
    let at = ExportCut { position, recorded_time: tail.system_time, writer_epoch: epoch_at(&cell, position).await };
    // A later commit above the cut never reaches the export.
    writer.apply_transaction(&put(3, 3, "after")).await.unwrap();

    let exported = export(&cell, at).await.unwrap();
    let reader = cell.reader(DATABASE).await;
    let root = reader.state().root.clone().expect("the reader opens from the flushed root");
    assert_eq!(exported.base.position, root.root_publish.through.0);
    assert_eq!(exported.base.catalog_root, root.root_publish.root);
    assert_eq!(exported.base.cut.system_time, root.root_publish.t_through);
    assert!(!exported.base.units.is_empty());
    assert!(exported.base.units.windows(2).all(|pair| pair[0].name < pair[1].name));
    for unit in &exported.base.units {
        let key = rtdb_unit_contract::key::ObjectKey::new(unit.name.clone()).unwrap();
        let expected = rtdb_store::ExpectedObject { sha256: unit.sealed_digest, length: None };
        let plain = cell.storage.store().read_object(&key, rtdb_store::ObjectRead::Sealed(&expected)).await.unwrap();
        assert_eq!(unit.bytes.as_slice(), plain.as_ref());
    }

    let records: Vec<_> = exported.suffix.iter().flat_map(|extent| &extent.records).collect();
    assert_eq!(records.first().map(|record| record.position), Some(root.root_publish.through.0 + 1));
    assert!(records.windows(2).all(|pair| pair[0].position + 1 == pair[1].position));
    assert_eq!(exported.through(), (at.position.0, at.recorded_time));
    let last = records.last().unwrap();
    assert_eq!(Cut::new(DATABASE.into_bytes(), last.version), tail.basis);
    use rtdb_tx::replay::source::ReplaySource as _;
    let log = cell.observer_log();
    let mut scan = log.read(DATABASE.into(), Lsn(records[0].position), at.position).unwrap();
    for record in &records {
        let (lsn, frame) = scan.next().await.unwrap().unwrap();
        let opened = cell.storage.open_record(lsn, &frame).await.unwrap();
        assert_eq!((lsn.0, opened.image.as_slice()), (record.position, record.batch.as_slice()));
    }
}

#[tokio::test]
async fn an_export_refuses_a_cut_whose_record_another_writer_tenure_wrote() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tail = writer.apply_transaction(&put(2, 2, "tail")).await.unwrap();
    let position = cell.committed(DATABASE).await;
    let writer_epoch = epoch_at(&cell, position).await;

    let held = ExportCut { position, recorded_time: tail.system_time, writer_epoch };
    assert_eq!(export(&cell, held).await.unwrap().through(), (position.0, tail.system_time));
    let other = ExportCut { writer_epoch: WriterEpoch(writer_epoch.0 + 1), ..held };
    let refused = export(&cell, other).await.err().expect("a cut named under another tenure is refused");
    assert_eq!(refused.code, rtdb_dr_export::errors::RECOVERY_WRITER_EPOCH);
}

#[tokio::test]
async fn an_export_at_its_root_position_still_checks_the_cut_records_writer_epoch() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let reader = cell.reader(DATABASE).await;
    let root = reader.state().root.clone().expect("the reader opens from the flushed root");
    let position = Lsn(root.root_publish.through.0);
    let writer_epoch = epoch_at(&cell, position).await;

    let at = ExportCut { position, recorded_time: root.root_publish.t_through, writer_epoch };
    let exported = export(&cell, at).await.unwrap();
    assert!(exported.suffix.is_empty());
    assert_eq!(exported.through(), (position.0, root.root_publish.t_through));
    let other = ExportCut { writer_epoch: WriterEpoch(writer_epoch.0 + 1), ..at };
    assert_eq!(export(&cell, other).await.err().unwrap().code, rtdb_dr_export::errors::RECOVERY_WRITER_EPOCH);
}

#[tokio::test]
async fn a_census_cut_is_the_committed_cut_an_export_reaches_exactly() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "flushed")).await.unwrap();
    writer.flush_writer().flush().await.unwrap().expect("live rows are due");
    let tail = writer.apply_transaction(&put(2, 2, "tail")).await.unwrap();
    let position = cell.committed(DATABASE).await;

    let log = cell.observer_log();
    let census = exporter(&cell.storage).committed_cut(log.as_ref(), DATABASE).await.unwrap();
    assert_eq!(census, ExportCut { position, recorded_time: tail.system_time, writer_epoch: epoch_at(&cell, position).await });
    assert_eq!(export(&cell, census).await.unwrap().through(), (position.0, tail.system_time));
}

#[tokio::test]
async fn park_exports_the_final_cut_under_its_tenure_and_wake_then_write_changes_the_park() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut captures = Vec::new();

    for node in [1, 2] {
        let mut writer = cell.writer(DATABASE, node).await;
        let receipt = writer.apply_transaction(&put(node, i64::from(node), "before park")).await.unwrap();
        let parked = writer.seat_lifecycle().park_cold().await.unwrap();
        let durable = cell.logs.durable_root(DATABASE).await.unwrap().unwrap();
        let image = cell.logs.image_of(DATABASE).await;
        let ColdRoot::Root(root) = image.decode().unwrap() else { panic!("parked root") };
        let exported = exporter(&cell.storage).export_park_image(DATABASE, &root).await.unwrap();
        assert!(exported.suffix.is_empty());
        assert!(!exported.base.units.is_empty());
        assert_eq!(exported.base.position, parked.end.through.0);
        assert_eq!(exported.base.cut.system_time, receipt.system_time);
        assert_eq!(durable.cursor().through(), parked.end.through);
        assert_eq!(durable.digest(), image.digest());
        captures.push((parked.generation.epoch(), parked.generation.segment(), parked.end.through));
    }
    let (old, new) = (captures[0], captures[1]);
    assert!(old.0.0 < new.0.0);
    assert_ne!(old.1, new.1);
    assert!(old.2 < new.2);
}

pub(crate) fn exporter(opener: &crate::DatabaseOpener) -> rtdb_dr_export::image_export::Exporter<'_, crate::DatabaseOpener> {
    rtdb_dr_export::image_export::Exporter::new(opener, opener.incidents().as_ref())
}
