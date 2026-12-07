//! Pure JSON and Kafka Connect JSON-with-schema decoders (Pass F §3.3, D4, I10-04, I10-27).
//!
//! Every numeric narrowing goes through `crate::admit` `TryFrom` primitives with zero silent
//! wrapping, truncation, or fallback defaults.

use base64::Engine;
use rtdb_source_state::RefusalCode;
use rtdb_value::{
    list_value::ListValue,
    logical::TimeUnit,
    ordered::StructFields,
    value::Value,
};
use serde_json::Value as JsonValue;

use crate::{
    Refusal,
    admit::{
        admit_decimal_bytes_be, admit_decimal_str, admit_epoch_millis, admit_f64_to_f32,
        admit_f64_to_i64, admit_i8, admit_i16, admit_i32, admit_utc_timestamp_value,
    },
};

/// Decodes a schemaless JSON payload into an exact RTDB [`Value`].
pub fn decode_schemaless_json(bytes: &[u8]) -> Result<Value, Refusal> {
    let raw: JsonValue = serde_json::from_slice(bytes)
        .map_err(|e| Refusal::new(RefusalCode::InvalidField, format!("Invalid JSON: {e}")))?;
    admit_json_value(&raw)
}

/// Decodes a Kafka Connect JSON envelope `{ "schema": ..., "payload": ... }` strictly against its
/// declared schema, or falls back to schemaless admission when `schema` is `null`.
pub fn decode_connect_json(bytes: &[u8]) -> Result<Value, Refusal> {
    let raw: JsonValue = serde_json::from_slice(bytes)
        .map_err(|e| Refusal::new(RefusalCode::InvalidField, format!("Invalid Connect JSON: {e}")))?;
    let Some(obj) = raw.as_object() else {
        return Err(Refusal::new(
            RefusalCode::SchemaMismatch,
            "Connect JSON envelope must be a JSON object with schema and payload",
        ));
    };
    let Some(payload) = obj.get("payload") else {
        return Err(Refusal::new(
            RefusalCode::SchemaMismatch,
            "Connect JSON envelope is missing payload",
        ));
    };
    match obj.get("schema") {
        None | Some(JsonValue::Null) => admit_json_value(payload),
        Some(schema) => admit_connect_schema_value(schema, payload),
    }
}

pub fn admit_json_value(value: &JsonValue) -> Result<Value, Refusal> {
    match value {
        JsonValue::Null => Ok(Value::Null),
        JsonValue::Bool(b) => Ok(Value::Bool(*b)),
        JsonValue::Number(n) => {
            if let Some(i) = n.as_i64() {
                Ok(Value::I64(i))
            } else if let Some(u) = n.as_u64() {
                Ok(Value::U64(u))
            } else if let Some(f) = n.as_f64() {
                if !f.is_finite() {
                    return Err(Refusal::new(
                        RefusalCode::Overflow,
                        format!("Non-finite JSON number {n}"),
                    ));
                }
                Ok(Value::F64(f))
            } else {
                Err(Refusal::new(
                    RefusalCode::Overflow,
                    format!("JSON number {n} cannot be represented"),
                ))
            }
        }
        JsonValue::String(s) => Ok(Value::Utf8(s.clone())),
        JsonValue::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                out.push(admit_json_value(item).map_err(|r| r.with_field(format!("[{idx}]")))?);
            }
            Ok(Value::List(ListValue::from(out)))
        }
        JsonValue::Object(map) => {
            let mut fields = StructFields::default();
            for (k, v) in map {
                let admitted = admit_json_value(v).map_err(|r| r.with_field(k.clone()))?;
                fields.insert(k.clone(), admitted);
            }
            Ok(Value::Struct(fields))
        }
    }
}

fn admit_connect_schema_value(schema: &JsonValue, payload: &JsonValue) -> Result<Value, Refusal> {
    let Some(schema_obj) = schema.as_object() else {
        return Err(Refusal::new(
            RefusalCode::SchemaMismatch,
            "Connect schema must be a JSON object",
        ));
    };
    let optional = schema_obj
        .get("optional")
        .and_then(JsonValue::as_bool)
        .unwrap_or(false);
    if payload.is_null() {
        if optional {
            return Ok(Value::Null);
        }
        if let Some(default) = schema_obj.get("default") {
            // Admits schema default strictly under the same schema (no silent coercions).
            if default.is_null() {
                return Err(Refusal::new(
                    RefusalCode::InvalidDefault,
                    "Non-optional Connect field has null default",
                ));
            }
            return admit_connect_schema_value(schema, default);
        }
        return Err(Refusal::new(
            RefusalCode::NullNotAllowed,
            "Null value for non-optional Connect schema field",
        ));
    }

    let logical_name = schema_obj.get("name").and_then(JsonValue::as_str);
    let params = schema_obj.get("parameters").and_then(JsonValue::as_object);
    let schema_type = schema_obj
        .get("type")
        .and_then(JsonValue::as_str)
        .ok_or_else(|| {
            Refusal::new(RefusalCode::SchemaMismatch, "Connect schema is missing type")
        })?;

    if let Some(logical) = logical_name {
        match logical {
            "org.apache.kafka.connect.data.Decimal" => {
                let scale = params
                    .and_then(|p| p.get("scale"))
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| {
                        Refusal::new(
                            RefusalCode::InvalidDecimal,
                            "Connect Decimal schema missing scale parameter",
                        )
                    })?
                    .parse::<i32>()
                    .map_err(|_| {
                        Refusal::new(RefusalCode::InvalidDecimal, "Invalid Connect Decimal scale")
                    })?;
                let decimal = match payload {
                    JsonValue::String(b64) => {
                        let raw = base64::engine::general_purpose::STANDARD
                            .decode(b64)
                            .map_err(|e| {
                                Refusal::new(
                                    RefusalCode::InvalidDecimal,
                                    format!("Invalid base64 Connect Decimal: {e}"),
                                )
                            })?;
                        admit_decimal_bytes_be(&raw, None, scale)?
                    }
                    JsonValue::Number(n) => admit_decimal_str(&n.to_string(), Some(scale))?,
                    _ => {
                        return Err(Refusal::new(
                            RefusalCode::InvalidDecimal,
                            "Unexpected JSON type for Connect Decimal",
                        ));
                    }
                };
                return Ok(Value::Decimal(decimal));
            }
            "org.apache.kafka.connect.data.Date" => {
                let days = admit_json_i64(payload)?;
                return Ok(Value::DateDay(admit_i32(days)?));
            }
            "org.apache.kafka.connect.data.Time" => {
                let ms = admit_i32(admit_json_i64(payload)?)?;
                let micros = i64::from(ms).checked_mul(1_000).ok_or_else(|| {
                    Refusal::new(RefusalCode::Overflow, "Connect Time overflows micros")
                })?;
                return Ok(Value::Time {
                    value: micros,
                    unit: TimeUnit::Microsecond,
                    bit_width: 64,
                });
            }
            "org.apache.kafka.connect.data.Timestamp" => {
                let ms = admit_json_i64(payload)?;
                return Ok(admit_utc_timestamp_value(admit_epoch_millis(ms)?));
            }
            _ => {}
        }
    }

    match schema_type {
        "boolean" => payload
            .as_bool()
            .map(Value::Bool)
            .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected boolean")),
        "int8" => Ok(Value::I8(admit_i8(admit_json_i64(payload)?)?)),
        "int16" => Ok(Value::I16(admit_i16(admit_json_i64(payload)?)?)),
        "int32" => Ok(Value::I32(admit_i32(admit_json_i64(payload)?)?)),
        "int64" => Ok(Value::I64(admit_json_i64(payload)?)),
        "float32" => {
            let f = admit_json_f64(payload)?;
            Ok(Value::F32(admit_f64_to_f32(f)?))
        }
        "float64" => Ok(Value::F64(admit_json_f64(payload)?)),
        "string" => payload
            .as_str()
            .map(|s| Value::Utf8(s.to_owned()))
            .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected string")),
        "bytes" => {
            let b64 = payload
                .as_str()
                .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected base64 bytes string"))?;
            let decoded = base64::engine::general_purpose::STANDARD
                .decode(b64)
                .map_err(|e| Refusal::new(RefusalCode::InvalidField, format!("Invalid base64: {e}")))?;
            Ok(Value::Binary(decoded))
        }
        "array" => {
            let elem_schema = schema_obj.get("items").ok_or_else(|| {
                Refusal::new(RefusalCode::SchemaMismatch, "Connect array schema missing items")
            })?;
            let arr = payload
                .as_array()
                .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected JSON array"))?;
            let mut out = Vec::with_capacity(arr.len());
            for (idx, item) in arr.iter().enumerate() {
                out.push(
                    admit_connect_schema_value(elem_schema, item)
                        .map_err(|r| r.with_field(format!("[{idx}]")))?,
                );
            }
            Ok(Value::List(ListValue::from(out)))
        }
        "map" => {
            let val_schema = schema_obj.get("values").ok_or_else(|| {
                Refusal::new(RefusalCode::SchemaMismatch, "Connect map schema missing values")
            })?;
            let map = payload
                .as_object()
                .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected JSON object for map"))?;
            let mut fields = StructFields::default();
            for (k, v) in map {
                let admitted = admit_connect_schema_value(val_schema, v)
                    .map_err(|r| r.with_field(k.clone()))?;
                fields.insert(k.clone(), admitted);
            }
            Ok(Value::Struct(fields))
        }
        "struct" => {
            let spec_fields = schema_obj
                .get("fields")
                .and_then(JsonValue::as_array)
                .ok_or_else(|| {
                    Refusal::new(RefusalCode::SchemaMismatch, "Connect struct schema missing fields")
                })?;
            let obj = payload
                .as_object()
                .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected JSON object for struct"))?;
            let mut fields = StructFields::default();
            for field_spec in spec_fields {
                let name = field_spec
                    .get("field")
                    .and_then(JsonValue::as_str)
                    .ok_or_else(|| {
                        Refusal::new(RefusalCode::SchemaMismatch, "Connect struct field missing name")
                    })?;
                let raw_val = obj.get(name).unwrap_or(&JsonValue::Null);
                let admitted = admit_connect_schema_value(field_spec, raw_val)
                    .map_err(|r| r.with_field(name.to_owned()))?;
                fields.insert(name.to_owned(), admitted);
            }
            Ok(Value::Struct(fields))
        }
        other => Err(Refusal::new(
            RefusalCode::UnmappedType,
            format!("Unknown Connect schema type {other:?}"),
        )),
    }
}

fn admit_json_i64(value: &JsonValue) -> Result<i64, Refusal> {
    let Some(n) = value.as_number() else {
        return Err(Refusal::new(RefusalCode::SchemaMismatch, "Expected integer"));
    };
    if let Some(i) = n.as_i64() {
        return Ok(i);
    }
    if let Some(f) = n.as_f64() {
        return admit_f64_to_i64(f);
    }
    Err(Refusal::new(RefusalCode::Overflow, format!("Integer {n} overflows i64")))
}

fn admit_json_f64(value: &JsonValue) -> Result<f64, Refusal> {
    let f = value
        .as_f64()
        .ok_or_else(|| Refusal::new(RefusalCode::SchemaMismatch, "Expected number"))?;
    if !f.is_finite() {
        return Err(Refusal::new(RefusalCode::Overflow, format!("Non-finite float {f}")));
    }
    Ok(f)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn connect_json_strictly_refuses_int8_overflow_instead_of_wrapping() {
        let payload = br#"{
            "schema": {
                "type": "struct",
                "fields": [
                    {"field": "tiny", "type": "int8", "optional": false}
                ]
            },
            "payload": {"tiny": 200}
        }"#;
        let err = decode_connect_json(payload).unwrap_err();
        assert_eq!(err.code, RefusalCode::Overflow);
        assert_eq!(err.field_path, vec!["tiny"]);
    }

    #[test]
    fn connect_json_admits_struct_and_rejects_missing_required_field() {
        let ok = br#"{
            "schema": {
                "type": "struct",
                "fields": [
                    {"field": "id", "type": "int64", "optional": false},
                    {"field": "note", "type": "string", "optional": true}
                ]
            },
            "payload": {"id": 9, "note": null}
        }"#;
        let Value::Struct(fields) = decode_connect_json(ok).unwrap() else {
            panic!("expected struct");
        };
        assert_eq!(fields.get("id"), Some(&Value::I64(9)));
        assert_eq!(fields.get("note"), Some(&Value::Null));

        let missing = br#"{
            "schema": {
                "type": "struct",
                "fields": [
                    {"field": "id", "type": "int64", "optional": false}
                ]
            },
            "payload": {}
        }"#;
        let err = decode_connect_json(missing).unwrap_err();
        assert_eq!(err.code, RefusalCode::NullNotAllowed);
        assert_eq!(err.field_path, vec!["id"]);
    }
}
