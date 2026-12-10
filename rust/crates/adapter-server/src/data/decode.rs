//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, Result};
use rtdb_adapter_api::data::v1 as proto;

const INVALID_DATA_REQUEST: Code = Code::new(
    "rtdb.data-api/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);

/// Validated byte-table name decoded once from `rtdb.data.v1.Table`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedTable {
    pub schema: String,
    pub name: String,
}

impl TryFrom<proto::Table> for DecodedTable {
    type Error = Anomaly;

    fn try_from(table: proto::Table) -> Result<Self> {
        if table.name.is_empty() {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "table.name must be nonempty",
            ));
        }
        let schema = if table.schema.is_empty() {
            "public".to_owned()
        } else {
            table.schema
        };
        Ok(Self {
            schema,
            name: table.name,
        })
    }
}

/// Validated half-open byte range (`[start, end)`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedByteRange {
    pub start: Vec<u8>,
    pub end: Option<Vec<u8>>,
}

impl TryFrom<proto::ByteRange> for DecodedByteRange {
    type Error = Anomaly;

    fn try_from(range: proto::ByteRange) -> Result<Self> {
        if let Some(end) = &range.end
            && range.start.as_ref() >= end.as_ref()
        {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "ByteRange start must be strictly less than end",
            ));
        }
        Ok(Self {
            start: range.start.to_vec(),
            end: range.end.map(|end| end.to_vec()),
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn decode_rejects_inverted_byte_range() {
        let bad_range = proto::ByteRange {
            start: b"z".to_vec().into(),
            end: Some(b"a".to_vec().into()),
        };
        assert!(DecodedByteRange::try_from(bad_range).is_err());
    }
}
