//! Pure primitive Kafka payload decoders and the generic [`KafkaRecordDecoder`] composing key
//! and value decoders under a folded [`DecodeContext`] (Pass F §3.2, §3.3, M11, D4).

use rtdb_source_state::RefusalCode;
use rtdb_value::{ordered::StructFields, value::Value};

use crate::{
    DecodeContext, DecodeError, DecodedRow, Decoder, RawRecord, Refusal, ResolvedSchema,
    admit::admit_charset,
    avro::{decode_avro_datum, parse_avro_schema},
    json::{decode_connect_json, decode_schemaless_json},
    protobuf::decode_protobuf_message,
};

/// Closed set of pure payload formats supported for Kafka record keys and values.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PayloadFormat {
    Avro,
    Protobuf,
    Json,
    ConnectJson,
    String,
    Bytes,
    Int16Be,
    Int32Be,
    Int64Be,
}

/// Pure synchronous Kafka record decoder built by `rtdb-source-kafka` from the folded
/// `DecodeEnvironment` and pinned reader schema (if any). Holds NO I/O handle and NO clock.
#[derive(Clone, Debug)]
pub struct KafkaRecordDecoder {
    context: DecodeContext,
    key_format: Option<PayloadFormat>,
    value_format: PayloadFormat,
    pinned_avro_reader: Option<apache_avro::Schema>,
}

impl KafkaRecordDecoder {
    pub fn new(
        context: DecodeContext,
        key_format: Option<PayloadFormat>,
        value_format: PayloadFormat,
        pinned_avro_reader_json: Option<&str>,
    ) -> Result<Self, Refusal> {
        let pinned_avro_reader = pinned_avro_reader_json
            .map(parse_avro_schema)
            .transpose()?;
        Ok(Self {
            context,
            key_format,
            value_format,
            pinned_avro_reader,
        })
    }

    fn decode_part(
        &self,
        format: &PayloadFormat,
        bytes: &[u8],
        schema: Option<&ResolvedSchema>,
        use_pinned_reader: bool,
    ) -> Result<Value, DecodeError> {
        match format {
            PayloadFormat::Avro => {
                let Some(ResolvedSchema::Avro { schema_json, .. }) = schema else {
                    return Err(Refusal::new(
                        RefusalCode::SchemaMismatch,
                        "Avro payload requires resolved writer schema",
                    )
                    .into());
                };
                let writer = parse_avro_schema(schema_json)?;
                let reader = if use_pinned_reader {
                    self.pinned_avro_reader.as_ref()
                } else {
                    None
                };
                decode_avro_datum(bytes, &writer, reader)
            }
            PayloadFormat::Protobuf => {
                let Some(ResolvedSchema::Protobuf {
                    descriptor_set,
                    message_name,
                    ..
                }) = schema
                else {
                    return Err(Refusal::new(
                        RefusalCode::SchemaMismatch,
                        "Protobuf payload requires resolved descriptor set",
                    )
                    .into());
                };
                decode_protobuf_message(bytes, descriptor_set, message_name)
            }
            PayloadFormat::Json => decode_schemaless_json(bytes).map_err(Into::into),
            PayloadFormat::ConnectJson => decode_connect_json(bytes).map_err(Into::into),
            PayloadFormat::String => admit_charset(bytes, self.context.charset())
                .map(Value::Utf8)
                .map_err(Into::into),
            PayloadFormat::Bytes => Ok(Value::Binary(bytes.to_vec())),
            PayloadFormat::Int16Be => {
                let arr: [u8; 2] = bytes.try_into().map_err(|_| {
                    Refusal::new(RefusalCode::InvalidField, format!("Expected 2 bytes for i16, got {}", bytes.len()))
                })?;
                Ok(Value::I16(i16::from_be_bytes(arr)))
            }
            PayloadFormat::Int32Be => {
                let arr: [u8; 4] = bytes.try_into().map_err(|_| {
                    Refusal::new(RefusalCode::InvalidField, format!("Expected 4 bytes for i32, got {}", bytes.len()))
                })?;
                Ok(Value::I32(i32::from_be_bytes(arr)))
            }
            PayloadFormat::Int64Be => {
                let arr: [u8; 8] = bytes.try_into().map_err(|_| {
                    Refusal::new(RefusalCode::InvalidField, format!("Expected 8 bytes for i64, got {}", bytes.len()))
                })?;
                Ok(Value::I64(i64::from_be_bytes(arr)))
            }
        }
    }
}

impl Decoder for KafkaRecordDecoder {
    fn decode(&self, record: &RawRecord) -> Result<DecodedRow, DecodeError> {
        let key = match (&self.key_format, &record.key) {
            (Some(fmt), Some(bytes)) => Some(
                self.decode_part(fmt, bytes, record.key_schema.as_ref(), false)
                    .map_err(|e| e.with_field("$key").with_position(record.position.clone()))?,
            ),
            _ => None,
        };

        let (fields, is_delete) = match &record.value {
            None => (StructFields::default(), true),
            Some(bytes) => {
                let val = self
                    .decode_part(&self.value_format, bytes, record.value_schema.as_ref(), true)
                    .map_err(|e| e.with_position(record.position.clone()))?;
                let fields = match val {
                    Value::Struct(map) => map,
                    scalar => {
                        let mut map = StructFields::default();
                        map.insert("value".into(), scalar);
                        map
                    }
                };
                (fields, record.is_delete)
            }
        };

        Ok(DecodedRow {
            position: record.position.clone(),
            origin: record.origin.clone(),
            timestamp: record.timestamp,
            key,
            fields,
            is_delete,
        })
    }
}

#[cfg(test)]
mod tests {
    use rtdb_source_state::{Charset, DecodeEnvironment, Lane, Mark, Position, UpstreamId};
    use rtdb_value::timestamp::Timestamp;

    use super::*;
    use crate::RecordOrigin;

    #[test]
    fn kafka_record_decoder_uses_folded_charset_and_handles_tombstone_deletes() {
        let env = DecodeEnvironment {
            charset: Charset::ShiftJis,
            ..DecodeEnvironment::default()
        };
        let ctx = DecodeContext::from_environment(&env).unwrap();
        let decoder = KafkaRecordDecoder::new(ctx, Some(PayloadFormat::String), PayloadFormat::Json, None).unwrap();
        let pos = Position {
            upstream: UpstreamId::kafka("c1", "t1").unwrap(),
            lane: Lane::Partition(0),
            mark: Mark::stream(5),
        };
        let raw = RawRecord {
            position: pos.clone(),
            origin: RecordOrigin::Kafka { topic: "orders".into(), partition: 0 },
            timestamp: Some(Timestamp(1_000)),
            key: Some(vec![0x82, 0xa0]), // Shift_JIS "あ"
            value: Some(br#"{"amount": 42}"#.to_vec()),
            key_schema: None,
            value_schema: None,
            headers: vec![],
            is_delete: false,
        };
        let row = decoder.decode(&raw).unwrap();
        assert_eq!(row.key, Some(Value::Utf8("あ".into())));
        assert_eq!(row.fields.get("amount"), Some(&Value::I64(42)));
        assert!(!row.is_delete);

        // Tombstone with null value produces delete row.
        let tombstone = RawRecord { value: None, ..raw };
        let deleted = decoder.decode(&tombstone).unwrap();
        assert!(deleted.is_delete);
        assert!(deleted.fields.is_empty());
    }
}
