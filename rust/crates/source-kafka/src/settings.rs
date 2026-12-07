use rtdb_record_decode::primitive::PayloadFormat;
use rtdb_source::{KafkaErrorInput, SourceFault, classify_kafka};
use rtdb_source_state::{KafkaSite, RtdbCheck};
use serde::{Deserialize, Serialize};

/// Secret-free Kafka source settings folded on the binding (`#[serde(deny_unknown_fields)]`).
/// Mirrors an entire topic (one lane per partition from Metadata; NO `partition`, NO `group_id`,
/// NO `remote`, NO Java property bags; Pass F M17, I10-05, I10-30, I10-36).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct KafkaSourceSettings {
    pub topic: String,
    #[serde(default)]
    pub key_format: Option<KafkaPayloadFormat>,
    pub value_format: KafkaPayloadFormat,
    #[serde(default = "default_max_fetch_bytes")]
    pub max_fetch_bytes: i32,
    #[serde(default = "default_fetch_max_wait_ms")]
    pub fetch_max_wait_ms: i32,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum KafkaPayloadFormat {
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

impl From<KafkaPayloadFormat> for PayloadFormat {
    fn from(value: KafkaPayloadFormat) -> Self {
        match value {
            KafkaPayloadFormat::Avro => Self::Avro,
            KafkaPayloadFormat::Protobuf => Self::Protobuf,
            KafkaPayloadFormat::Json => Self::Json,
            KafkaPayloadFormat::ConnectJson => Self::ConnectJson,
            KafkaPayloadFormat::String => Self::String,
            KafkaPayloadFormat::Bytes => Self::Bytes,
            KafkaPayloadFormat::Int16Be => Self::Int16Be,
            KafkaPayloadFormat::Int32Be => Self::Int32Be,
            KafkaPayloadFormat::Int64Be => Self::Int64Be,
        }
    }
}

fn default_max_fetch_bytes() -> i32 {
    1024 * 1024
}

fn default_fetch_max_wait_ms() -> i32 {
    500
}

impl KafkaSourceSettings {
    pub fn decode_and_validate(bytes: &[u8]) -> Result<Self, SourceFault> {
        let settings: Self = serde_json::from_slice(bytes).map_err(|_| {
            classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidSettings),
            )
        })?;
        if settings.topic.is_empty()
            || settings.max_fetch_bytes <= 0
            || settings.fetch_max_wait_ms <= 0
        {
            return Err(classify_kafka(
                KafkaSite::Metadata,
                KafkaErrorInput::Check(RtdbCheck::InvalidSettings),
            ));
        }
        Ok(settings)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kafka_settings_refuse_partition_group_id_and_unknown_properties() {
        let with_partition = br#"{"topic":"orders","value_format":"json","partition":0}"#;
        assert!(matches!(
            KafkaSourceSettings::decode_and_validate(with_partition),
            Err(SourceFault::Misconfigured(_))
        ));
        let with_group = br#"{"topic":"orders","value_format":"json","group_id":"g1"}"#;
        assert!(matches!(
            KafkaSourceSettings::decode_and_validate(with_group),
            Err(SourceFault::Misconfigured(_))
        ));
        let ok = br#"{"topic":"orders","key_format":"string","value_format":"avro"}"#;
        let parsed = KafkaSourceSettings::decode_and_validate(ok).unwrap();
        assert_eq!(parsed.topic, "orders");
        assert_eq!(parsed.value_format, KafkaPayloadFormat::Avro);
    }
}
