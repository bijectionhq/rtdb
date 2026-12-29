//! Typed tables (`dev/doc/typed-tables.adoc`): declared columns over the system columns `_id`, `_key_prefix`, `_units` and
//! native valid time, with the predicates, queries and stored form the typed data verbs share.

pub use rtdb_tx_derive::typed::{cells, derive, placer};
pub mod routers;
pub mod router_maintenance;
pub use rtdb_typed_index::seek::{Index, places_key};

#[cfg(test)]
mod tests {
    use std::collections::{BTreeMap, BTreeSet};

    use rtdb_budget::memory::MemoryBudget;
    use rtdb_schema::model::{F32, F64, Row, ValidTime, Value};
    use rtdb_storage_encoding::value::Value as Stored;

    use super::cells::{cells, document};

    /// A replay reads the cells from the record. Their document must be the author's, in its layout too: here elements of a
    /// list omit a nullable struct and a nullable point.
    #[test]
    fn a_put_has_one_document_before_and_after_the_record() {
        use arrow_array::Array;
        use crate::family::{fields, fields_of};

        let point = Value::Point { lon: F64(-0.0), lat: F64(42.5) };
        let inner = Value::Struct(BTreeMap::from([("x".into(), Value::Int64(1))]));
        let columns = BTreeMap::from([
            ("flag".into(), Value::Bool(false)), ("whole".into(), Value::Int64(i64::MIN)),
            ("float".into(), Value::Float64(F64(f64::from_bits(0x7ff8_0000_0000_0001)))), ("minus".into(), Value::Float64(F64(-0.0))),
            ("amount".into(), Value::Decimal { scale: 3, unscaled: -1_234_567 }), ("text".into(), Value::Utf8(String::new())),
            ("bytes".into(), Value::Binary(Vec::new())), ("owner".into(), Value::Id(b"o".to_vec())),
            ("shape".into(), Value::Geometry(vec![1, 2, 3])), ("at".into(), Value::Timestamp(-12)), ("spot".into(), point.clone()),
            ("embedding".into(), Value::Vector(vec![F32(-0.0), F32(f32::from_bits(0x7fc0_0001))])),
            ("absent".into(), Value::Null), ("none".into(), Value::List(Vec::new())), ("hollow".into(), Value::Struct(BTreeMap::new())),
            ("lists".into(), Value::List(vec![Value::List(Vec::new()), Value::List(vec![Value::Int64(1)])])),
            ("items".into(), Value::List(vec![
                Value::Struct(BTreeMap::from([("s".into(), inner), ("p".into(), point)])),
                Value::Struct(BTreeMap::new()),
                Value::Struct(BTreeMap::from([("late".into(), Value::Utf8("z".into()))])),
            ])),
        ]);
        let row = Row {
            key: rtdb_schema::model::PrimaryKey { prefix: b"p".to_vec(), suffix: b"k".to_vec() }, units: BTreeSet::from([b"u".to_vec()]),
            valid: ValidTime { from: 10, to: None }, expires: Some(99), columns,
        };
        let mut cells = cells(&row).unwrap();
        cells.sort_keys();
        cells.insert("_id".into(), Stored::Binary(row.key()));
        let memory = MemoryBudget::new(1 << 20);
        let authored = document(&cells, &memory).unwrap();
        let replayed = document(&fields_of(Some(fields(&cells))).unwrap(), &memory).unwrap();
        assert_eq!(authored.array().data_type(), replayed.array().data_type());
        assert_eq!(authored.array().to_data(), replayed.array().to_data());
    }
}
