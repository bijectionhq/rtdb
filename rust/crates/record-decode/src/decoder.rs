use rtdb_source_state::Position;
use rtdb_value::{ordered::StructFields, timestamp::Timestamp, value::Value};

use crate::DecodeError;

/// Origin metadata of an upstream record, consulted by `Mirror`'s table routing rule (D3, I10-38).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum RecordOrigin {
    Postgres { schema: String, table: String },
    Kafka { topic: String, partition: i32 },
}

impl RecordOrigin {
    pub fn origin_key(&self) -> String {
        match self {
            Self::Postgres { schema, table } => format!("{schema}.{table}"),
            Self::Kafka { topic, .. } => topic.clone(),
        }
    }
}

/// Immutable schema fetched by the upstream reader by immutable schema id before calling the pure
/// synchronous [`Decoder`] (Pass F §3.2, M11, M13).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ResolvedSchema {
    /// Raw Avro JSON schema text keyed by immutable schema id.
    Avro { id: i32, schema_json: String },
    /// Serialized `FileDescriptorSet` plus fully-qualified message name keyed by immutable id.
    Protobuf {
        id: i32,
        descriptor_set: Vec<u8>,
        message_name: String,
    },
    /// JSON Schema definition text keyed by immutable schema id.
    JsonSchema { id: i32, schema_json: String },
}

/// Raw record yielded by an `UpstreamReader` after all I/O and immutable schema fetches complete.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct RawRecord {
    pub position: Position,
    pub origin: RecordOrigin,
    pub timestamp: Option<Timestamp>,
    pub key: Option<Vec<u8>>,
    pub value: Option<Vec<u8>>,
    pub key_schema: Option<ResolvedSchema>,
    pub value_schema: Option<ResolvedSchema>,
    pub headers: Vec<(String, Vec<u8>)>,
    pub is_delete: bool,
}

/// Decoded row emitted directly by [`Decoder`] without any Arrow intermediate (Pass F §3.3, I10-21).
#[derive(Clone, Debug, PartialEq)]
pub struct DecodedRow {
    pub position: Position,
    pub origin: RecordOrigin,
    pub timestamp: Option<Timestamp>,
    pub key: Option<Value>,
    pub fields: StructFields<Value>,
    pub is_delete: bool,
}

/// Pure, synchronous decoder built by an adapter from the binding's folded [`DecodeEnvironment`]
/// (Pass F §1.4, §2, §3.2, M11, D4). Holds no I/O handle and no clock.
pub trait Decoder: Send + Sync {
    fn decode(&self, record: &RawRecord) -> Result<DecodedRow, DecodeError>;
}
