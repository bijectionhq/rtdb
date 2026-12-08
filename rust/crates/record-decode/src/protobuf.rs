//! Pure Protobuf record decoder via `prost-reflect` over immutable `FileDescriptorSet` schemas
//! (Pass F §3.2, §3.3, M13, D4).

use prost_reflect::{
    DescriptorPool, DynamicMessage, Kind, MapKey, MessageDescriptor, ReflectMessage,
    Value as ProtoValue,
};
use rtdb_source_state::RefusalCode;
use rtdb_value::{
    list_value::ListValue,
    logical::TimeUnit,
    ordered::StructFields,
    value::Value,
};

use crate::{
    DecodeError, Refusal,
    admit::{admit_epoch_nanos_exact, admit_utc_timestamp_value},
};

/// Decodes a Protobuf binary message under an immutable `FileDescriptorSet` and message name.
pub fn decode_protobuf_message(
    payload: &[u8],
    descriptor_set: &[u8],
    message_name: &str,
) -> Result<Value, DecodeError> {
    let pool = DescriptorPool::decode(descriptor_set).map_err(|e| {
        Refusal::new(
            RefusalCode::SchemaMismatch,
            format!("Invalid protobuf descriptor set: {e}"),
        )
    })?;
    let descriptor = pool.get_message_by_name(message_name).ok_or_else(|| {
        Refusal::new(
            RefusalCode::SchemaMismatch,
            format!("Protobuf message {message_name:?} not found in descriptor set"),
        )
    })?;
    decode_with_descriptor(payload, &descriptor)
}

pub fn decode_with_descriptor(
    payload: &[u8],
    descriptor: &MessageDescriptor,
) -> Result<Value, DecodeError> {
    let message = DynamicMessage::decode(descriptor.clone(), payload).map_err(|e| {
        Refusal::new(
            RefusalCode::SchemaMismatch,
            format!("Protobuf decode failed: {e}"),
        )
    })?;
    admit_message(&message).map_err(Into::into)
}

fn admit_message(message: &DynamicMessage) -> Result<Value, Refusal> {
    let descriptor = message.descriptor();
    let full_name = descriptor.full_name();
    match full_name {
        "google.protobuf.Timestamp" => {
            let secs = message
                .get_field_by_name("seconds")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let nanos = message
                .get_field_by_name("nanos")
                .and_then(|v| v.as_i32())
                .unwrap_or(0);
            if !(0..1_000_000_000).contains(&nanos) {
                return Err(Refusal::new(
                    RefusalCode::InvalidTimestamp,
                    format!("Protobuf Timestamp nanos {nanos} out of range"),
                ));
            }
            let total_nanos = i128::from(secs) * 1_000_000_000 + i128::from(nanos);
            let ts = admit_epoch_nanos_exact(total_nanos)?;
            return Ok(admit_utc_timestamp_value(ts));
        }
        "google.protobuf.Duration" => {
            let secs = message
                .get_field_by_name("seconds")
                .and_then(|v| v.as_i64())
                .unwrap_or(0);
            let nanos = message
                .get_field_by_name("nanos")
                .and_then(|v| v.as_i32())
                .unwrap_or(0);
            let total_nanos = i128::from(secs) * 1_000_000_000 + i128::from(nanos);
            if total_nanos % 1_000 != 0 {
                return Err(Refusal::new(
                    RefusalCode::PrecisionLoss,
                    format!("Protobuf Duration nanos {total_nanos} has sub-microsecond precision"),
                ));
            }
            let micros = i64::try_from(total_nanos / 1_000).map_err(|_| {
                Refusal::new(RefusalCode::Overflow, "Protobuf Duration overflows i64 micros")
            })?;
            return Ok(Value::Duration {
                value: micros,
                unit: TimeUnit::Microsecond,
            });
        }
        "google.protobuf.BoolValue"
        | "google.protobuf.Int32Value"
        | "google.protobuf.Int64Value"
        | "google.protobuf.UInt32Value"
        | "google.protobuf.UInt64Value"
        | "google.protobuf.FloatValue"
        | "google.protobuf.DoubleValue"
        | "google.protobuf.StringValue"
        | "google.protobuf.BytesValue" => {
            let field = message.descriptor().get_field_by_name("value").ok_or_else(|| {
                Refusal::new(RefusalCode::SchemaMismatch, "Wrapper message missing value field")
            })?;
            let val = message.get_field(&field);
            return admit_proto_value(val.as_ref(), &field.kind());
        }
        _ => {}
    }

    let mut fields = StructFields::default();
    for field in message.descriptor().fields() {
        let name = field.name().to_owned();
        if field.supports_presence() && !message.has_field(&field) {
            fields.insert(name, Value::Null);
            continue;
        }
        let val = message.get_field(&field);
        let admitted = admit_proto_value(val.as_ref(), &field.kind())
            .map_err(|r| r.with_field(name.clone()))?;
        fields.insert(name, admitted);
    }
    Ok(Value::Struct(fields))
}

fn admit_proto_value(val: &ProtoValue, kind: &Kind) -> Result<Value, Refusal> {
    match val {
        ProtoValue::Bool(b) => Ok(Value::Bool(*b)),
        ProtoValue::I32(i) => Ok(Value::I32(*i)),
        ProtoValue::I64(i) => Ok(Value::I64(*i)),
        ProtoValue::U32(u) => Ok(Value::U32(*u)),
        ProtoValue::U64(u) => Ok(Value::U64(*u)),
        ProtoValue::F32(f) => Ok(Value::F32(*f)),
        ProtoValue::F64(f) => Ok(Value::F64(*f)),
        ProtoValue::String(s) => Ok(Value::Utf8(s.clone())),
        ProtoValue::Bytes(b) => Ok(Value::Binary(b.to_vec())),
        ProtoValue::EnumNumber(n) => {
            if let Kind::Enum(desc) = kind
                && let Some(ev) = desc.get_value(*n)
            {
                return Ok(Value::Utf8(ev.name().to_owned()));
            }
            Err(Refusal::new(
                RefusalCode::InvalidField,
                format!("Unknown protobuf enum number {n}"),
            ))
        }
        ProtoValue::Message(msg) => admit_message(msg),
        ProtoValue::List(items) => {
            let mut out = Vec::with_capacity(items.len());
            for (idx, item) in items.iter().enumerate() {
                out.push(
                    admit_proto_value(item, kind)
                        .map_err(|r| r.with_field(format!("[{idx}]")))?,
                );
            }
            Ok(Value::List(ListValue::from(out)))
        }
        ProtoValue::Map(map) => {
            let val_kind = match kind {
                Kind::Message(entry) => entry.map_entry_value_field().kind(),
                other => other.clone(),
            };
            let mut entries = Vec::with_capacity(map.len());
            for (k, v) in map {
                let key_val = match k {
                    MapKey::Bool(b) => Value::Bool(*b),
                    MapKey::I32(i) => Value::I32(*i),
                    MapKey::I64(i) => Value::I64(*i),
                    MapKey::U32(u) => Value::U32(*u),
                    MapKey::U64(u) => Value::U64(*u),
                    MapKey::String(s) => Value::Utf8(s.clone()),
                };
                let admitted = admit_proto_value(v, &val_kind)?;
                entries.push((key_val, admitted));
            }
            Ok(Value::Map {
                entries,
                sorted: false,
            })
        }
    }
}

#[cfg(test)]
mod tests {
    use prost::Message;
    use prost_types::{
        DescriptorProto, FieldDescriptorProto, FileDescriptorProto, FileDescriptorSet,
        field_descriptor_proto::{Label, Type},
    };

    use super::*;

    #[test]
    fn protobuf_decoder_admits_dynamic_message_and_refuses_unknown_enum() {
        let fds = FileDescriptorSet {
            file: vec![FileDescriptorProto {
                name: Some("event.proto".into()),
                package: Some("test".into()),
                syntax: Some("proto3".into()),
                message_type: vec![DescriptorProto {
                    name: Some("Item".into()),
                    field: vec![
                        FieldDescriptorProto {
                            name: Some("id".into()),
                            number: Some(1),
                            label: Some(Label::Optional as i32),
                            r#type: Some(Type::Int64 as i32),
                            ..Default::default()
                        },
                        FieldDescriptorProto {
                            name: Some("name".into()),
                            number: Some(2),
                            label: Some(Label::Optional as i32),
                            r#type: Some(Type::String as i32),
                            ..Default::default()
                        },
                    ],
                    ..Default::default()
                }],
                ..Default::default()
            }],
        };
        let pool = DescriptorPool::from_file_descriptor_set(fds.clone()).unwrap();
        let desc = pool.get_message_by_name("test.Item").unwrap();
        let mut msg = DynamicMessage::new(desc.clone());
        msg.set_field_by_name("id", ProtoValue::I64(77));
        msg.set_field_by_name("name", ProtoValue::String("widget".into()));
        let bytes = msg.encode_to_vec();

        let Value::Struct(fields) =
            decode_protobuf_message(&bytes, &fds.encode_to_vec(), "test.Item").unwrap()
        else {
            panic!("expected struct");
        };
        assert_eq!(fields.get("id"), Some(&Value::I64(77)));
        assert_eq!(fields.get("name"), Some(&Value::Utf8("widget".into())));
    }
}
