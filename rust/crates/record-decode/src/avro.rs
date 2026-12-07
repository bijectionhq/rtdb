//! Pure Avro record decoder under immutable writer/reader schemas (Pass F §3.2, §3.3, M13, D4).
//!
//! Uses `apache-avro` strictly for binary datum decoding against immutable schemas fetched by the
//! reader; every value passes through `crate::admit` exact-conversion primitives with zero silent
//! narrowing or lossy replacement.

use apache_avro::{Schema as AvroSchema, from_avro_datum, from_avro_datum_schemata, types::Value as AvroValue};
use rtdb_source_state::RefusalCode;
use rtdb_value::{
    list_value::ListValue,
    logical::TimeUnit,
    ordered::StructFields,
    value::Value,
};

use crate::{
    DecodeError, Refusal,
    admit::{
        admit_decimal_bytes_be, admit_epoch_micros, admit_epoch_millis, admit_utc_timestamp_value,
        admit_uuid_str,
    },
};

/// Parses and validates an immutable Avro schema JSON string, including strict admission of any
/// field defaults (Pass F §3.3, I10-27).
pub fn parse_avro_schema(schema_json: &str) -> Result<AvroSchema, Refusal> {
    let schema = AvroSchema::parse_str(schema_json).map_err(|e| {
        Refusal::new(
            RefusalCode::SchemaMismatch,
            format!("Invalid Avro schema: {e}"),
        )
    })?;
    admit_schema_defaults(&schema)?;
    Ok(schema)
}

fn admit_schema_defaults(schema: &AvroSchema) -> Result<(), Refusal> {
    match schema {
        AvroSchema::Record(record) => {
            for field in &record.fields {
                if let Some(default) = &field.default {
                    validate_avro_default(&field.schema, default)
                        .map_err(|r| r.with_field(field.name.clone()))?;
                }
                admit_schema_defaults(&field.schema)
                    .map_err(|r| r.with_field(field.name.clone()))?;
            }
        }
        AvroSchema::Array(arr) => admit_schema_defaults(&arr.items)?,
        AvroSchema::Map(map) => admit_schema_defaults(&map.types)?,
        AvroSchema::Union(union) => {
            for variant in union.variants() {
                admit_schema_defaults(variant)?;
            }
        }
        _ => {}
    }
    Ok(())
}

fn validate_avro_default(schema: &AvroSchema, default: &serde_json::Value) -> Result<(), Refusal> {
    let target = match schema {
        AvroSchema::Union(u) => u.variants().first().unwrap_or(schema),
        other => other,
    };
    let ok = match (target, default) {
        (AvroSchema::Null, serde_json::Value::Null) => true,
        (AvroSchema::Boolean, serde_json::Value::Bool(_)) => true,
        (AvroSchema::Int | AvroSchema::Date | AvroSchema::TimeMillis, serde_json::Value::Number(n)) => {
            n.as_i64().and_then(|v| i32::try_from(v).ok()).is_some()
        }
        (
            AvroSchema::Long
            | AvroSchema::TimeMicros
            | AvroSchema::TimestampMillis
            | AvroSchema::TimestampMicros
            | AvroSchema::LocalTimestampMillis
            | AvroSchema::LocalTimestampMicros,
            serde_json::Value::Number(n),
        ) => n.as_i64().is_some(),
        (AvroSchema::Float | AvroSchema::Double, serde_json::Value::Number(n)) => {
            n.as_f64().is_some_and(f64::is_finite)
        }
        (AvroSchema::String | AvroSchema::Uuid | AvroSchema::Bytes | AvroSchema::Fixed(_) | AvroSchema::Decimal(_), serde_json::Value::String(_)) => true,
        (AvroSchema::Enum(e), serde_json::Value::String(s)) => e.symbols.contains(s),
        (AvroSchema::Array(_), serde_json::Value::Array(_)) => true,
        (AvroSchema::Map(_) | AvroSchema::Record(_), serde_json::Value::Object(_)) => true,
        _ => false,
    };
    if !ok {
        return Err(Refusal::new(
            RefusalCode::InvalidDefault,
            format!("Avro schema default {default} does not match field schema {target:?}"),
        ));
    }
    Ok(())
}

/// Decodes an Avro binary payload (without Confluent 5-byte wire header) under immutable `writer`
/// schema and optional pinned `reader` schema into an exact RTDB [`Value`].
pub fn decode_avro_datum(
    mut payload: &[u8],
    writer: &AvroSchema,
    reader: Option<&AvroSchema>,
) -> Result<Value, DecodeError> {
    let datum = match reader {
        Some(reader_schema) => from_avro_datum_schemata(writer, &[], &mut payload, Some(reader_schema)),
        None => from_avro_datum(writer, &mut payload, None),
    }
    .map_err(|e| Refusal::new(RefusalCode::SchemaMismatch, format!("Avro decode failed: {e}")))?;
    if !payload.is_empty() {
        return Err(Refusal::new(
            RefusalCode::SchemaMismatch,
            format!("Trailing {} bytes after Avro datum", payload.len()),
        )
        .into());
    }
    let effective = reader.unwrap_or(writer);
    admit_avro_value(datum, effective).map_err(Into::into)
}

fn admit_avro_value(val: AvroValue, schema: &AvroSchema) -> Result<Value, Refusal> {
    match val {
        AvroValue::Null => Ok(Value::Null),
        AvroValue::Boolean(b) => Ok(Value::Bool(b)),
        AvroValue::Int(i) => Ok(Value::I32(i)),
        AvroValue::Long(l) => Ok(Value::I64(l)),
        AvroValue::Float(f) => Ok(Value::F32(f)),
        AvroValue::Double(d) => Ok(Value::F64(d)),
        AvroValue::Bytes(b) => Ok(Value::Binary(b)),
        AvroValue::Fixed(_, b) => Ok(Value::FixedSizeBinary(b)),
        AvroValue::String(s) => Ok(Value::Utf8(s)),
        AvroValue::Enum(_, symbol) => Ok(Value::Utf8(symbol)),
        AvroValue::Uuid(u) => Ok(Value::Uuid(*u.as_bytes())),
        AvroValue::Date(days) => Ok(Value::DateDay(days)),
        AvroValue::TimeMillis(ms) => {
            let micros = i64::from(ms).checked_mul(1_000).ok_or_else(|| {
                Refusal::new(RefusalCode::Overflow, format!("Avro TimeMillis {ms} overflows micros"))
            })?;
            Ok(Value::Time {
                value: micros,
                unit: TimeUnit::Microsecond,
                bit_width: 64,
            })
        }
        AvroValue::TimeMicros(us) => Ok(Value::Time {
            value: us,
            unit: TimeUnit::Microsecond,
            bit_width: 64,
        }),
        AvroValue::TimestampMillis(ms) => Ok(admit_utc_timestamp_value(admit_epoch_millis(ms)?)),
        AvroValue::TimestampMicros(us) => Ok(admit_utc_timestamp_value(admit_epoch_micros(us)?)),
        AvroValue::LocalTimestampMillis(ms) => {
            let ts = admit_epoch_millis(ms)?;
            Ok(Value::Timestamp {
                value: ts.0,
                unit: TimeUnit::Microsecond,
                timezone: None,
            })
        }
        AvroValue::LocalTimestampMicros(us) => {
            let ts = admit_epoch_micros(us)?;
            Ok(Value::Timestamp {
                value: ts.0,
                unit: TimeUnit::Microsecond,
                timezone: None,
            })
        }
        AvroValue::Decimal(dec) => {
            let (precision, scale) = match schema {
                AvroSchema::Decimal(d) => (Some(d.precision as i32), d.scale as i32),
                _ => (None, 0),
            };
            let bytes = Vec::<u8>::try_from(dec).map_err(|e| {
                Refusal::new(RefusalCode::InvalidDecimal, format!("Avro decimal bytes error: {e}"))
            })?;
            Ok(Value::Decimal(admit_decimal_bytes_be(&bytes, precision, scale)?))
        }
        AvroValue::Union(idx, inner) => {
            let branch_schema = match schema {
                AvroSchema::Union(u) => u.variants().get(idx as usize).unwrap_or(schema),
                other => other,
            };
            admit_avro_value(*inner, branch_schema)
        }
        AvroValue::Array(items) => {
            let elem_schema = match schema {
                AvroSchema::Array(a) => a.items.as_ref(),
                other => other,
            };
            let mut out = Vec::with_capacity(items.len());
            for (idx, item) in items.into_iter().enumerate() {
                out.push(
                    admit_avro_value(item, elem_schema)
                        .map_err(|r| r.with_field(format!("[{idx}]")))?,
                );
            }
            Ok(Value::List(ListValue::from(out)))
        }
        AvroValue::Map(entries) => {
            let val_schema = match schema {
                AvroSchema::Map(m) => m.types.as_ref(),
                other => other,
            };
            let mut fields = StructFields::default();
            for (k, v) in entries {
                let admitted = admit_avro_value(v, val_schema)
                    .map_err(|r| r.with_field(k.clone()))?;
                fields.insert(k, admitted);
            }
            Ok(Value::Struct(fields))
        }
        AvroValue::Record(record_fields) => {
            let schema_fields = match schema {
                AvroSchema::Record(r) => Some(&r.fields),
                _ => None,
            };
            let mut fields = StructFields::default();
            for (idx, (name, v)) in record_fields.into_iter().enumerate() {
                let fschema = schema_fields
                    .and_then(|sf| sf.get(idx))
                    .map(|f| &f.schema)
                    .unwrap_or(schema);
                let admitted = admit_avro_value(v, fschema)
                    .map_err(|r| r.with_field(name.clone()))?;
                fields.insert(name, admitted);
            }
            Ok(Value::Struct(fields))
        }
        AvroValue::Duration(d) => {
            let months = i32::try_from(u32::from(d.months())).map_err(|_| {
                Refusal::new(RefusalCode::Overflow, "Avro duration months overflows i32")
            })?;
            let days = i32::try_from(u32::from(d.days())).map_err(|_| {
                Refusal::new(RefusalCode::Overflow, "Avro duration days overflows i32")
            })?;
            let nanos = i64::from(u32::from(d.millis())) * 1_000_000;
            Ok(Value::IntervalMonthDayNano {
                months,
                days,
                nanoseconds: nanos,
            })
        }
        AvroValue::TimestampNanos(ns) => {
            let ts = crate::admit::admit_epoch_nanos_exact(i128::from(ns))?;
            Ok(admit_utc_timestamp_value(ts))
        }
        AvroValue::LocalTimestampNanos(ns) => {
            let ts = crate::admit::admit_epoch_nanos_exact(i128::from(ns))?;
            Ok(Value::Timestamp {
                value: ts.0,
                unit: TimeUnit::Microsecond,
                timezone: None,
            })
        }
        AvroValue::BigDecimal(_) => Err(Refusal::new(
            RefusalCode::UnmappedType,
            "Unbounded Avro big-decimal requires explicit decimal precision/scale",
        )),
        AvroValue::BigInt(bi) => {
            let text = bi.to_string();
            Ok(Value::Utf8(text))
        }
        AvroValue::Bytes(_) => unreachable!(),
    }
}

/// Validates and admits a UUID logical string if stored as string.
pub fn admit_avro_uuid_string(text: &str) -> Result<Value, Refusal> {
    Ok(Value::Uuid(admit_uuid_str(text)?))
}

#[cfg(test)]
mod tests {
    use apache_avro::to_avro_datum;

    use super::*;

    #[test]
    fn avro_decoder_admits_record_and_rejects_invalid_schema_default() {
        let schema_json = r#"{
            "type": "record",
            "name": "Order",
            "fields": [
                {"name": "id", "type": "long"},
                {"name": "label", "type": "string", "default": "ok"}
            ]
        }"#;
        let schema = parse_avro_schema(schema_json).unwrap();
        let datum = AvroValue::Record(vec![
            ("id".into(), AvroValue::Long(42)),
            ("label".into(), AvroValue::String("first".into())),
        ]);
        let bytes = to_avro_datum(&schema, datum).unwrap();
        let decoded = decode_avro_datum(&bytes, &schema, None).unwrap();
        let Value::Struct(fields) = decoded else {
            panic!("expected struct");
        };
        assert_eq!(fields.get("id"), Some(&Value::I64(42)));
        assert_eq!(fields.get("label"), Some(&Value::Utf8("first".into())));

        let bad_default = r#"{
            "type": "record",
            "name": "Bad",
            "fields": [
                {"name": "count", "type": "int", "default": "not-an-int"}
            ]
        }"#;
        let err = parse_avro_schema(bad_default).unwrap_err();
        assert_eq!(err.code, RefusalCode::InvalidDefault);
        assert_eq!(err.field_path, vec!["count"]);
    }
}
