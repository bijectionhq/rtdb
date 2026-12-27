use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value};

use super::*;
use crate::test_support::{Cell, DATABASE};

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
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
    let reader = cell.reader(DATABASE).await;
    let log = reader.segment_log();
    let mut scan = log.records_for_replay(at..=at);
    let (_, bytes) = scan.next().await.unwrap().unwrap();
    log.decode_record_frame(&bytes).unwrap().2.epoch
}

async fn export(cell: &Cell, at: ExportCut) -> Result<ExportedHistory> {
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.map_err(rtdb_log::log_anomaly)?;
    cell.storage.export_image(log, head, at).await
}

#[test]
fn the_receipt_lookup_distinguishes_absence_from_a_failed_read() {
    use export_step::receipt_status;
    assert_eq!(receipt_status::<u64, u8>(Ok(Some(0))), Ok(true));
    assert_eq!(receipt_status::<u64, u8>(Ok(None)), Ok(false));
    assert_eq!(receipt_status::<u64, u8>(Err(9)), Err(9));
}

#[test]
fn suffix_chunks_keep_every_record_in_order_without_an_empty_tail() {
    for count in [0, 1, SUFFIX_RECORDS, SUFFIX_RECORDS + 1, 2 * SUFFIX_RECORDS] {
        let end = u64::try_from(count).unwrap();
        let records = (0..end).map(|position| ImageRecord {
            position, version: position, system_time: Timestamp::MIN, batch: Zeroizing::new(Vec::new()),
        }).collect();
        let chunks = split(DATABASE, records);
        assert_eq!(chunks.len(), count.div_ceil(SUFFIX_RECORDS));
        assert!(chunks.iter().all(|chunk| chunk.database == DATABASE && (1..=SUFFIX_RECORDS).contains(&chunk.records.len())));
        assert!(chunks.iter().flat_map(|chunk| chunk.records.iter().map(|record| record.position)).eq(0..end));
    }
}

#[test]
fn an_export_below_the_checkpoint_floor_never_answers_empty() {
    for store in [None, Some(7u8)] {
        for slots in [false, true] {
            assert!(matches!(export_step::deadlines_from(store, slots, 4, 5), Deadlines::Retired));
        }
    }
    assert!(matches!(export_step::deadlines_from(None::<u8>, false, 5, 5), Deadlines::Empty));
    assert!(matches!(export_step::deadlines_from(None::<u8>, true, 5, 5), Deadlines::Unreadable));
    assert!(matches!(export_step::deadlines_from(Some(7), true, 5, 5), Deadlines::Read(7)));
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
    assert_eq!(refused.code, crate::errors::RECOVERY_UNCOMMITTED);

    let wrong_time = ExportCut { position: committed, recorded_time: Timestamp(tail.system_time.0 + 1), writer_epoch };
    let refused = export(&cell, wrong_time).await.err().expect("a cut recorded at another time is refused");
    assert_eq!(refused.code, crate::errors::RECOVERY_CUT_UNREACHABLE);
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
    assert_eq!(refused.code, crate::errors::RECOVERY_UNROOTED);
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
        let key = rtdb_blob::key::ObjectKey::new(unit.name.clone()).unwrap();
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
    let mut scan = reader.segment_log().records_for_replay(Lsn(records[0].position)..=at.position);
    for record in &records {
        let (lsn, bytes) = scan.next().await.unwrap().unwrap();
        assert_eq!((lsn.0, bytes.as_ref()), (record.position, record.batch.as_slice()));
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
    assert_eq!(refused.code, crate::errors::RECOVERY_WRITER_EPOCH);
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
    assert_eq!(export(&cell, other).await.err().unwrap().code, crate::errors::RECOVERY_WRITER_EPOCH);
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

    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.map_err(rtdb_log::log_anomaly).unwrap();
    let census = cell.storage.committed_cut(log, head).await.unwrap();
    assert_eq!(census, ExportCut { position, recorded_time: tail.system_time, writer_epoch: epoch_at(&cell, position).await });
    assert_eq!(export(&cell, census).await.unwrap().through(), (position.0, tail.system_time));
}

struct ParkExport {
    cell: DatabaseOpener,
    log: DatabaseLog,
    captured: std::sync::Mutex<Vec<(WriterEpoch, logkeeper_contract::SegmentId, Lsn, Timestamp, [u8; 32])>>,
}

#[async_trait::async_trait]
impl crate::CertifyPark for ParkExport {
    async fn certify(&self, image: crate::ParkImage<'_>) -> Result<()> {
        let head = self.log.head().await.map_err(rtdb_log::log_error)?;
        assert_eq!(head.value.segment().unwrap().id, image.segment);
        let tenure = image.evidence.verify(self.log.verifier.as_ref()).unwrap();
        assert_eq!(tenure.segment_key, image.signer.public_key());
        assert!(tenure.holds(image.root.through));
        let exported = self.cell.export_park_image(&self.log, image.root).await?;
        assert!(exported.suffix.is_empty());
        assert!(!exported.base.units.is_empty());
        assert_eq!(exported.base.position, image.root.through.0);
        let root = logkeeper_contract::root_digest(&ColdRoot::Root(image.root.clone()).encode()?);
        self.captured.lock().unwrap().push((
            image.epoch, image.segment, image.root.through, exported.base.cut.system_time, root,
        ));
        Ok(())
    }
}

#[tokio::test]
async fn park_exports_the_final_cut_under_its_tenure_and_wake_then_write_changes_the_park() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let capture = ParkExport {
        cell: cell.storage.clone(),
        log: cell.logs.observer(DATABASE),
        captured: Default::default(),
    };

    for node in [1, 2] {
        let mut writer = cell.writer(DATABASE, node).await;
        let receipt = writer.apply_transaction(&put(node, i64::from(node), "before park")).await.unwrap();
        let parked = writer.seat_lifecycle().park_cold_with(Some(&capture)).await.unwrap();
        let head = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
        let checkpoint = head.value.checkpoint().unwrap();
        let captures = capture.captured.lock().unwrap();
        let (_, _, through, time, root) = captures.last().copied().unwrap();
        assert_eq!((through, root), (checkpoint.through, checkpoint.opaque_root_digest));
        assert_eq!(time, receipt.system_time);
    }
    let captures = capture.captured.lock().unwrap();
    let (old, new) = (captures[0], captures[1]);
    assert!(old.0.0 < new.0.0);
    assert_ne!(old.1, new.1);
    assert!(old.2 < new.2);
}

/// Unrun.
#[test]
fn an_image_with_an_open_erase_of_whole_rows_is_told_with_its_newest_one() {
    assert!(not_covered(DATABASE, Version(9), &[]).is_none());
    let open = [(3, 90), (7, 80)].map(|(position, erase_by)| WholeRows { position, erase_by: Timestamp(erase_by) });
    let told = not_covered(DATABASE, Version(9), &open).unwrap();
    assert_eq!(told.kind, crate::incidents::RECOVERY_IMAGE_NOT_COVERED_TOTAL);
    assert_eq!(told.database, Some(DATABASE.to_string()));
    assert!(told.detail.contains("version 9") && told.detail.contains("2 erases") && told.detail.contains("version 7")
        && told.detail.contains("end by 90 "), "{}", told.detail);
}

#[test]
fn the_last_possible_root_still_scans_its_tenure_record() {
    use super::export_step::scan_from;

    assert_eq!(scan_from(u64::MAX, u64::MAX), u64::MAX);
    assert_eq!(scan_from(u64::MAX - 1, u64::MAX), u64::MAX);
    assert_eq!(scan_from(3, 7), 4);
    assert_eq!(scan_from(0, 0), 0);
}
