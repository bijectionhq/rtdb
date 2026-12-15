use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value};

use super::*;
use crate::test_support::{Cell, DATABASE};

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None, client_admission_tag: None, write_admission: None, anchor: Default::default(),
        key: vec![key; 16],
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

async fn export(cell: &Cell, at: ExportCut) -> Result<ExportedHistory> {
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.map_err(rtdb_log::log_anomaly)?;
    cell.storage.export_image(log, head, at).await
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

    let above = ExportCut { position: Lsn(committed.0 + 1), recorded_time: tail.system_time };
    let refused = export(&cell, above).await.err().expect("an uncommitted cut is refused");
    assert_eq!(refused.code, crate::errors::RECOVERY_UNCOMMITTED);

    let wrong_time = ExportCut { position: committed, recorded_time: Timestamp(tail.system_time.0 + 1) };
    let refused = export(&cell, wrong_time).await.err().expect("a cut recorded at another time is refused");
    assert_eq!(refused.code, crate::errors::RECOVERY_CUT_UNREACHABLE);
}

#[tokio::test]
async fn an_export_below_the_first_root_is_refused_until_the_database_flushes() {
    let cell = Cell::new();
    cell.create(DATABASE).await;
    let mut writer = cell.writer(DATABASE, 1).await;
    let first = writer.apply_transaction(&put(1, 1, "unflushed")).await.unwrap();
    let at = ExportCut { position: cell.committed(DATABASE).await, recorded_time: first.system_time };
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
    let at = ExportCut { position: cell.committed(DATABASE).await, recorded_time: tail.system_time };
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
        let plain = cell.storage.store().read_source(UnitSource::Unit(&key), None).await.unwrap();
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
