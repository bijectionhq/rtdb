use super::*;

fn object(kind: ObjectKind) -> ObjectId {
    ObjectId {
        database: Uuid::from_u128(7),
        kind,
        epoch: u64::MAX,
        seq: 42,
        digest: [0xab; 32],
    }
}

#[test]
fn recovery_custody_requires_a_restore_and_a_non_nil_operation() {
    let checkpoint = Checkpoint {
        manifest: object(ObjectKind::Manifest),
        through: 9,
        key_generation: 2,
        restore: false,
        recovery_operation: Some(Uuid::from_u128(11)),
    };
    assert!(Record::Checkpoint(checkpoint).encode().is_err());
    let invalid_operation = Checkpoint {
        manifest: object(ObjectKind::Manifest),
        through: 9,
        key_generation: 2,
        restore: true,
        recovery_operation: Some(Uuid::nil()),
    };
    assert!(Record::Checkpoint(invalid_operation).encode().is_err());
}

#[test]
fn record_kinds_round_trip_with_fixed_tags() {
    let manifest = object(ObjectKind::Manifest);
    let pin = Pin {
        id: Uuid::from_u128(42),
        manifest,
        until: Some(0),
    };
    let records = [
        Record::Tx {
            payload: vec![2, 4, 8],
            objects: vec![object(ObjectKind::File)],
        },
        Record::Checkpoint(Checkpoint {
            manifest,
            through: 9,
            key_generation: 2,
            restore: true,
            recovery_operation: Some(Uuid::from_u128(11)),
        }),
        Record::Lease { until: i64::MIN },
        Record::Pin(pin.clone()),
        Record::Unpin { id: pin.id },
        Record::KeyRotate {
            generation: 3,
            at: u64::MAX,
        },
        Record::Settle { tx_lsn: 1 },
        Record::Refuse { tx_lsn: u64::MAX },
        Record::KeyRetirement {
            generation: 3,
            rotation_lsn: u64::MAX,
            observed_at: i64::MIN,
            unreadable_by: Some(i64::MAX),
            armed: true,
        },
        Record::WriterRelease { lease_until: i64::MAX },
        Record::DeploymentRetirement { lease_until: i64::MAX },
        Record::RankedCatalog(RankedCatalog {
            manifest,
            position: 8,
            system_time: i64::MIN,
            key_generation: 2,
        }),
        Record::Commissioned,
        Record::StorePurgeFloor {
            since: Basis::new([0xab; 16], u64::MAX),
            keep_from: u64::MAX - 1,
        },
        Record::StorePurgeReclaim {
            since: Basis::new([0xab; 16], u64::MAX),
            keep_from: u64::MAX - 1,
            clock: StorePurgeClock { census_micros: 7, lower_bound_micros: 8 },
        },
        Record::StoreHold {
            change: StoreHoldChange::Retain(OrderedStoreHold {
                basis: Basis::new([0xab; 16], 12), id: [1; 16], reader: [2; 32], expires_at_micros: 25, change_history: true,
                watch_turn: Some(OrderedStoreWatchTurn { receipt: [3; 16], receiver: StoreWatchReceiver { session: [4; 16], drain_key: [5; 32] } }),
            }),
            lower_bound_micros: 4,
        },
        Record::Hold(Hold { id: [6; 16], from: u64::MAX, until: Some(i64::MIN) }),
        Record::Unhold { id: [6; 16] },
        Record::HoldingRelease { hold: [8; 16], lease_until: i64::MAX },
    ];
    for (i, record) in records.into_iter().enumerate() {
        let encoded = record.encode().unwrap();
        // Field 13 belonged to the removed `Recovered` record and stays unused.
        let field = i as u8 + 1 + u8::from(i >= 12);
        let tag = (field << 3) | 2;
        if tag >= 128 {
            assert_eq!(&encoded[RECORD_HEADER.len()..][..2], &[tag, 1]);
        } else {
            assert_eq!(encoded[RECORD_HEADER.len()], tag);
        }
        assert_eq!(Record::decode(&encoded).unwrap(), record);
    }
}

#[test]
fn an_open_ended_hold_round_trips() {
    let hold = Record::Hold(Hold { id: [7; 16], from: 1, until: None });
    assert_eq!(Record::decode(&hold.encode().unwrap()).unwrap(), hold);
}

#[test]
fn store_purge_census_requires_ordered_clock_coverage() {
    let since = Basis::new([0xab; 16], 8);
    let record = |census_micros, lower_bound_micros| Record::StorePurgeReclaim {
        since, keep_from: 7, clock: StorePurgeClock { census_micros, lower_bound_micros },
    };
    assert!(record(7, 6).encode().is_err());
    assert!(record(-1, 6).encode().is_err());
    let before_first_sample = record(0, -1);
    assert_eq!(Record::decode(&before_first_sample.encode().unwrap()).unwrap(), before_first_sample);
}

#[test]
fn malformed_record_envelopes_are_refused() {
    let mut bytes = Record::Lease { until: 10 }.encode().unwrap();
    for end in 0..bytes.len() {
        assert!(Record::decode(&bytes[..end]).is_err());
    }
    bytes[RECORD_HEADER.len() - 1] += 1;
    assert!(Record::decode(&bytes).is_err());

    let mut unknown = RECORD_HEADER.to_vec();
    unknown.extend_from_slice(&[0xaa, 0x01, 0]);
    assert!(Record::decode(&unknown).is_err());
    // A hold names its 16-byte ID.
    for tag in [0x92, 0x9a, 0xa2] {
        let mut short = RECORD_HEADER.to_vec();
        short.extend_from_slice(&[tag, 0x01, 3, 0x0a, 1, 7]);
        assert!(Record::decode(&short).is_err(), "{tag:#x}");
    }
    let mut missing_floor_basis = RECORD_HEADER.to_vec();
    missing_floor_basis.extend_from_slice(&[0x7a, 0]);
    assert!(Record::decode(&missing_floor_basis).is_err());
    assert!(
        Record::Checkpoint(Checkpoint {
            manifest: object(ObjectKind::File),
            through: 3,
            key_generation: 1,
            restore: false,
            recovery_operation: None,
        })
        .encode()
        .is_err()
    );
}

#[test]
fn manifest_round_trips_complete_file_and_pin_state() {
    let manifest = Manifest {
        sql: Some(SqlCheckpointFiles {
            state: ObjectId { seq: 40, ..object(ObjectKind::File) },
            runs: ObjectId { seq: 41, ..object(ObjectKind::File) },
        }),
        recovery_base: None,
        files: vec![object(ObjectKind::File)],
        pins: vec![Pin {
            id: Uuid::from_u128(42),
            manifest: object(ObjectKind::Manifest),
            until: None,
        }],
        store_holds: vec![OrderedStoreHold { basis: Basis::new([0xab; 16], 12), id: [1; 16], reader: [2; 32], expires_at_micros: 25,
            change_history: true, watch_turn: Some(OrderedStoreWatchTurn { receipt: [3; 16], receiver: StoreWatchReceiver { session: [4; 16], drain_key: [5; 32] } }) }],
        journal_holds: vec![Hold { id: [6; 16], from: 4, until: Some(31) }],
        payload: vec![1, 2, 3],
    };
    let encoded = manifest.encode().unwrap();
    assert_eq!(Manifest::decode(&encoded).unwrap(), manifest);
    assert!(Record::decode(&encoded).is_err());
}

#[test]
fn key_parsing_accepts_only_canonical_paths() {
    let id = object(ObjectKind::File);
    let key = id.to_string();
    assert_eq!(key.parse::<ObjectId>().unwrap(), id);
    for key in [
        key.replace("/42/", "/042/"),
        key.replace("ab", "AB"),
        format!("{key}/suffix"),
        key.replace("/file/", "/other/"),
    ] {
        assert!(key.parse::<ObjectId>().is_err(), "{key}");
    }
}
