use rtdb_format_keys::ordered_index_key::Atom;
use rtdb_storage_encoding::value::Value;

#[test]
fn an_unsigned_value_is_keyed_as_sql_compares_it() {
    for mut value in [Value::U8(200), Value::U16(7), Value::U32(u32::MAX), Value::U64(u64::MAX), Value::U64(5)] {
        let keyed = Atom::of(&value);
        rtdb_columnar::admit_execution_value(&mut value).unwrap();
        assert_eq!(keyed, Atom::of(&value), "{value:?}");
    }
    assert_eq!(Atom::of(&Value::U64(u64::MAX)), Some(Atom::Integer(-1)));
}
