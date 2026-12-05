#[cfg(feature = "arrow")]
use rtdb_value::value::Value;
use {rtdb_types::{ReplicaPosition, SourcePosition, StorageEpoch}, rtdb_value::id::{EntityId, TableRef}};

fn iids() -> rtdb_types::TableIids {
    rtdb_types::LineageKeys::derive(&[0x5a; 32]).unwrap().table(&TableRef::new("public", "docs"))
}

#[test]
fn binary_owned_handles_preserve_full_unsigned_byte_order_and_type() {
    let keys: &[&[u8]] = &[&[], &[0], &[0, 0], &[0, 255], &[128], &[255]];
    let ids: Vec<_> = keys.iter().map(|key| EntityId::Binary(key.to_vec())).collect();
    assert!(ids.windows(2).all(|pair| pair[0] < pair[1]));
    let handles: Vec<_> = ids.iter().map(EntityId::handle_bytes).collect();
    assert!(handles.windows(2).all(|pair| pair[0] < pair[1]));
    for ((id, handle), key) in ids.iter().zip(handles).zip(keys) {
        assert_eq!(handle.split_first(), Some((&4, *key)));
        assert_eq!(EntityId::from_handle_bytes(&handle).unwrap(), *id);
        #[cfg(feature = "arrow")]
        {
            assert_eq!(id.as_value().owned_entity_id().unwrap(), *id);
            assert_eq!(id.as_value().entity_id().unwrap_err().code, "xtdb/invalid-id");
        }
    }
    let text = EntityId::String("00ff".into());
    assert_ne!(text.handle_bytes(), ids[3].handle_bytes());
    assert_ne!(iids().of(&text), iids().of(&ids[3]));
    assert!(EntityId::from_handle_bytes(&[5, 0]).is_err());
}

#[cfg(feature = "arrow")]
#[test]
fn signed_integer_width_does_not_change_identity() {
    let ids = [Value::I8(-1), Value::I16(-1), Value::I32(-1), Value::I64(-1)];
    let iid = iids().of(&ids[0].entity_id().unwrap());
    for value in ids { assert_eq!(iids().of(&value.entity_id().unwrap()), iid); }
    assert_ne!(iid, iids().of(&EntityId::String("-1".into())));
    assert!(Value::U64(1).entity_id().is_err());
    assert!(Value::F64(1.0).entity_id().is_err());
    assert!(Value::Null.entity_id().is_err());
}

#[test]
fn message_ids_preserve_epoch_offsets_and_before_first_sentinels() {
    for epoch in [0, 3, 32767] {
        let position = SourcePosition::from_epoch_offset(StorageEpoch(epoch), 123).unwrap();
        assert_eq!(position.epoch(), StorageEpoch(epoch));
        assert_eq!(position.offset(), 123);
        assert_eq!(position.after_offset(StorageEpoch(epoch)), 123);
    }
    assert_eq!(SourcePosition::from_epoch_offset(StorageEpoch(0), 123).unwrap().0, 123);
    assert_eq!(ReplicaPosition::from_epoch_offset(StorageEpoch(1), -1).unwrap().0, (1_i64 << 48) - 1);
    assert_eq!(SourcePosition(-1).after_offset(StorageEpoch(0)), -1);
    assert_eq!(SourcePosition::from_epoch_offset(StorageEpoch(3), 123).unwrap().after_offset(StorageEpoch(4)), -1);
    assert!(SourcePosition::from_epoch_offset(StorageEpoch(0), 1_i64 << 48).is_err());
}

#[test]
fn message_ids_reject_epochs_that_cannot_preserve_signed_order() {
    let maximum = StorageEpoch(32767);
    let last_offset = (1_i64 << 48) - 1;
    let last = ReplicaPosition::from_epoch_offset(maximum, last_offset).unwrap();
    let prior = ReplicaPosition::from_epoch_offset(StorageEpoch(maximum.0 - 1), last_offset).unwrap();
    assert_eq!(last.0, i64::MAX);
    assert!(prior < last);
    assert_eq!(last.after_offset(maximum), last_offset);
    for epoch in [i32::MIN, -1, 32768, 65535, 65536, i32::MAX] {
        for offset in [-1, 0, last_offset] {
            assert_eq!(SourcePosition::from_epoch_offset(StorageEpoch(epoch), offset).unwrap_err().code, "xtdb/invalid-log-epoch");
            assert_eq!(ReplicaPosition::from_epoch_offset(StorageEpoch(epoch), offset).unwrap_err().code, "xtdb/invalid-log-epoch");
        }
    }
}
