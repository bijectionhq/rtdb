use rtdb_log::physical::Head;
use rtdb_value::timestamp::Timestamp;
use crate::pipeline::test_support::{Cell as TestCell, DATABASE};
use rtdb_tx::transact::{Cell as TxCell, Effects, GuardedWrite, Row, RowEffect, Window};
use {rtdb_value::{id::{EntityId, TableRef}, ordered::StructFields, value::Value}, rtdb_domain::retry_identity::RetryIdentity};

fn put(key: u8, id: i64, text: &str) -> GuardedWrite {
    GuardedWrite {
        adapter: None,
        request_digest: None,
        request_memory: None,
        client_admission_tag: None,
        write_admission: None,
        anchor: Default::default(),
        key: RetryIdentity::perpetual([key.max(1); 16]).unwrap(),
        require: vec![],
        window: Window::default(),
        guards: vec![],
        then: RowEffect::Put {
            table: TableRef::new("public", "docs"),
            rows: vec![Row {
                id: EntityId::Integer(id),
                valid: None,
                cells: StructFields::from([("text".into(), TxCell::Value(Value::Utf8(text.into())))]),
            }],
            if_absent: false,
        }
        .into(),
        otherwise: Effects::default(),
        requires: vec![],
    }
}

#[tokio::test]
async fn parked_floor_matches_writer_retention_floor_for_cold_head() {
    let cell = TestCell::new();
    cell.create(DATABASE).await;
    cell.at(1_000_000);
    let mut writer = cell.writer(DATABASE, 1).await;
    writer.apply_transaction(&put(1, 1, "first")).await.unwrap();
    cell.at(2_000_000);
    writer.apply_transaction(&put(2, 2, "second")).await.unwrap();
    let parked = writer.seat_lifecycle().park_cold().await.unwrap();
    let cold = writer.seat_lifecycle().seal_parked(parked).await.unwrap();
    let log = cell.logs.observer(DATABASE);

    let via_reader = cell
        .storage
        .reader_at_head(log.clone(), cold.clone(), cell.storage.store().as_ref())
        .await
        .unwrap()
        .retention_floor(Some(rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(3_000_000))))
        .await
        .unwrap();
    let via_standalone = cell
        .storage
        .parked_floor()
        .retention_floor(&log, &cold, rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(3_000_000)))
        .await
        .unwrap();
    assert_eq!(via_standalone, via_reader);
}

#[tokio::test]
async fn parked_floor_refuses_hot_head_without_opening_a_writer() {
    let cell = TestCell::new();
    cell.create(DATABASE).await;
    let _writer = cell.writer(DATABASE, 1).await;
    let log = cell.logs.observer(DATABASE);
    let head = log.head().await.unwrap();
    assert!(matches!(head.value, Head::Open { .. }));

    let error = cell
        .storage
        .parked_floor()
        .retention_floor(&log, &head, rtdb_domain::lapse::WitnessedLower::from_persisted_widened(Timestamp(1_000_000)))
        .await
        .unwrap_err();
    assert_eq!(error.code, rtdb_log::no_writer().code);
}
