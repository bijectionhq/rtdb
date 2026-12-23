//! After the purge of an erase, a snapshot of the database holds none of the erased content except the keys of rows, in either
//! form and in any cut. An erase that left such a key is not answered as purged.
//!
//! A snapshot is written without compression or encryption, so the search looks for the markers in its bytes. It sees no value
//! that is stored only in a computed form, and nothing of a snapshot that a client exported before the erase.

use rtdb_typed::{instant::{Edit, Op, Sample}, model::ValidMode, purge::ErasureState};

use super::*;

const UNIT: &[u8] = b"unit/q7w8e9r0t1y2";
const KEPT: &str = "kept0u1i2o3p4";
/// The value of a row, the value that replaces it, the value and the unit of a deleted row, and each part of a sample.
const ERASED: [&str; 9] = [
    "row0a1s2d3f4g5", "next0h1j2k3l4z", "gone0x1c2v3b4n", "unit/q7w8e9r0t1y2", "place0m1n2b3v4", "series0c1x2z3l4", "keyof0k1j2h3g4",
    "sample0f1d2s3a4", "label0p1o2i3u4",
];

fn samples() -> TableName { TableName::new("app", "samples").unwrap() }

fn sample() -> Mutation {
    let [.., place, series, key, value, label] = ERASED.map(|marker| marker.as_bytes().to_vec());
    Mutation::InstantSeries(Edit {
        table: samples(), place, series_id: series, key_payload: key, label: label.clone(),
        op: Op::Put(Sample {
            at_micros: 4, accepted_micros: None, expires_after_micros: None, expires_micros: None, value, label, units: [UNIT.to_vec()].into(),
        }),
    })
}

/// A trim of the same series that hits no sample. It names the series all the same.
fn empty_trim() -> Mutation {
    let Mutation::InstantSeries(edit) = sample() else { unreachable!() };
    Mutation::InstantSeries(Edit { op: Op::Span { from: 40, to: Some(50) }, ..edit })
}

/// A database whose retained cuts hold each marker.
fn written() -> MemoryDatabase {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let series = Mutation::Define(TableDef {
        table: samples(), valid_mode: ValidMode::Instant, expires: true, indexes: vec![], place_by: None, domain: None,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    });
    let steps = [
        vec![definition(), series],
        vec![put(1, ERASED[0], UNIT), put(2, ERASED[2], UNIT), put(3, KEPT, b"unit/kept"), sample()],
        vec![put(1, ERASED[1], UNIT), Mutation::Delete {
            table: table(), place: b"one".to_vec(), id: vec![2], units: [UNIT.to_vec()].into(),
        }, empty_trim()],
    ];
    for (time, ops) in (1..).zip(steps) { assert!(matches!(apply(&mut db, time, ops), Evidence::Applied { .. })); }
    db
}

fn found(bytes: &[u8]) -> Vec<&'static str> {
    ERASED.into_iter().chain([KEPT])
        .filter(|marker| bytes.windows(marker.len()).any(|window| window == marker.as_bytes())).collect()
}

fn erase(db: &mut MemoryDatabase, time: u8) -> [u8; 16] {
    let Evidence::Applied { erasures, .. } = apply(db, time, vec![erase_unit(UNIT)]) else { panic!("applied erase") };
    erasures[0]
}

#[test]
fn no_snapshot_holds_erased_content_after_the_purge_except_the_keys_that_keep_the_erase_pending() {
    let mut db = written();
    let all: Vec<_> = ERASED.into_iter().chain([KEPT]).collect();
    assert_eq!(found(&db.export_full_snapshot_bytes().unwrap()), all, "the search is blind");

    let id = erase(&mut db, 4);
    let (full, materialized) = (db.export_full_snapshot_bytes().unwrap(), db.export_snapshot_bytes().unwrap());
    let key = rtdb_value::place::row_key(b"one", &[1]);
    for bytes in [&full, &materialized] {
        assert_eq!(found(bytes), [KEPT]);
        assert!(bytes.windows(key.len()).any(|window| window == key), "without the key the erase could settle");
    }
    let state = db.erase_status(&id).unwrap();
    assert!(matches!(state, ErasureState::Pending { family_masked: true, .. }));
    assert_eq!(MemoryDatabase::from_full_snapshot_bytes(db.key, &full).unwrap().erase_status(&id).unwrap(), state);
    assert_eq!(MemoryDatabase::from_snapshot_bytes(db.key, &materialized).unwrap().erase_status(&id).unwrap(), state);
}

/// A second erase of the unit finds no version, and the key that the first one left is still there.
#[test]
fn an_erase_repeated_over_a_kept_key_is_not_purged_either() {
    let mut db = written();
    erase(&mut db, 4);
    let again = erase(&mut db, 5);
    assert!(matches!(db.erase_status(&again).unwrap(), ErasureState::Pending { .. }));
}

#[test]
fn an_erase_that_reached_only_samples_is_purged_in_every_member() {
    let mut db = MemoryDatabase::create([1; 16], [9; 32]);
    let series = Mutation::Define(TableDef {
        table: samples(), valid_mode: ValidMode::Instant, expires: true, indexes: vec![], place_by: None, domain: None,
        columns: ["value", "label"].map(|name| ColumnDef {
            name: name.into(), ty: ColumnType::Binary, nullable: false, backfill: None,
        }).into(),
    });
    for (time, ops) in (1..).zip([vec![definition(), series], vec![put(3, KEPT, b"unit/kept"), sample()]]) {
        assert!(matches!(apply(&mut db, time, ops), Evidence::Applied { .. }));
    }
    let mut fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    let id = erase(&mut db, 4);
    assert!(matches!(db.erase_status(&id).unwrap(), ErasureState::Pending { .. }));
    fork.purge(Timestamp(5)).unwrap();
    let state = db.erase_status(&id).unwrap();
    let ErasureState::Purged { observed, evidence, .. } = &state else { panic!("purged family") };
    assert_eq!((*observed, &evidence.databases[..]), (Timestamp(5), &[DatabaseId(db.id), DatabaseId(fork.id)][..]));
    let reopened = MemoryDatabase::from_full_snapshot_bytes(db.key, &db.export_full_snapshot_bytes().unwrap()).unwrap();
    assert_eq!(reopened.erase_status(&id).unwrap(), state);
}

/// The control: a fork that has not settled the erase of its parent still holds the content.
#[test]
fn a_fork_holds_erased_content_until_its_purge() {
    let mut db = written();
    let mut fork = db.fork([2; 16], db.head, db.key, ForkShare::Branch(None)).unwrap();
    let id = erase(&mut db, 4);
    assert_eq!(db.purged_members(&id), [(DatabaseId(db.id), Some(Timestamp(4))), (DatabaseId(fork.id), None)]);
    assert!(found(&fork.export_full_snapshot_bytes().unwrap()).contains(&ERASED[1]), "the search is blind");

    fork.purge(Timestamp(5)).unwrap();
    assert_eq!(db.purged_members(&id)[1].1, Some(Timestamp(5)));
    for member in [&db, &fork] { assert_eq!(found(&member.export_full_snapshot_bytes().unwrap()), [KEPT]); }
}
