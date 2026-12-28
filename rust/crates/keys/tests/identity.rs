use rtdb_storage_encoding::value::Value;
use rtdb_storage_encoding::id::{EntityId, TableRef};

fn iids() -> rtdb_storage_encoding::id::TableIids {
    rtdb_keys::lineage::LineageKeys::derive(&[0x5a; 32]).unwrap().table(&TableRef::new("public", "docs"))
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
                {
            assert_eq!(id.as_value().owned_entity_id().unwrap(), *id);
            assert_eq!(id.as_value().entity_id().unwrap_err().code.name, "rtdb.value/invalid-id");
        }
    }
    let text = EntityId::String("00ff".into());
    assert_ne!(text.handle_bytes(), ids[3].handle_bytes());
    assert_ne!(iids().of(&text), iids().of(&ids[3]));
    assert!(EntityId::from_handle_bytes(&[5, 0]).is_err());
}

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
