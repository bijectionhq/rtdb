//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use rtdb_value::error::{Anomaly, Code, IncorrectKind, Kind, LimitKind, Result};
use rtdb_wire::data::v1 as proto;
use uuid::Uuid;

/// Maximum number of database entries admitted in a single `ChangesManyRequest` (DEVIATIONS §changes_many).
pub const MAX_CHANGES_MANY_ENTRIES: usize = 1024;

const INVALID_DATA_REQUEST: Code = Code::new(
    "rtdb.data-api/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);

const CHANGES_MANY_LIMIT: Code = Code::new(
    "rtdb.data-api/changes-many-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)),
);

/// Validated 16-byte database identity decoded once from a `rtdb.data.v1` request.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct DecodedDatabaseId(pub [u8; 16]);

impl DecodedDatabaseId {
    pub fn from_wire(bytes: &[u8]) -> Result<Self> {
        let id = Uuid::from_slice(bytes).map_err(|_| {
            Anomaly::from_code(INVALID_DATA_REQUEST, "database_id must be exactly 16 bytes")
        })?;
        Ok(Self(*id.as_bytes()))
    }
}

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
            && range.start.as_slice() >= end.as_slice()
        {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "ByteRange start must be strictly less than end",
            ));
        }
        Ok(Self {
            start: range.start,
            end: range.end,
        })
    }
}

/// One validated entry inside [`DecodedChangesMany`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedChangesManyEntry {
    pub database_id: DecodedDatabaseId,
    pub table: DecodedTable,
    pub ranges: Vec<DecodedByteRange>,
    pub after: u64,
    pub projection: i32,
}

impl TryFrom<proto::ChangesManyEntry> for DecodedChangesManyEntry {
    type Error = Anomaly;

    fn try_from(entry: proto::ChangesManyEntry) -> Result<Self> {
        let database_id = DecodedDatabaseId::from_wire(&entry.database_id)?;
        let table = entry
            .table
            .ok_or_else(|| Anomaly::from_code(INVALID_DATA_REQUEST, "ChangesManyEntry requires table"))?
            .try_into()?;
        let ranges = entry
            .ranges
            .into_iter()
            .map(DecodedByteRange::try_from)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            database_id,
            table,
            ranges,
            after: entry.after,
            projection: entry.projection,
        })
    }
}

/// Validated `rtdb.data.v1.ChangesManyRequest` enforcing the 1024-entry bound at decode.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedChangesMany {
    pub entries: Vec<DecodedChangesManyEntry>,
    pub limit: u32,
    pub wait_until_micros: Option<i64>,
}

impl TryFrom<proto::ChangesManyRequest> for DecodedChangesMany {
    type Error = Anomaly;

    fn try_from(request: proto::ChangesManyRequest) -> Result<Self> {
        if request.entries.is_empty() {
            return Err(Anomaly::from_code(
                INVALID_DATA_REQUEST,
                "ChangesManyRequest requires at least one entry",
            ));
        }
        if request.entries.len() > MAX_CHANGES_MANY_ENTRIES {
            return Err(Anomaly::from_code(
                CHANGES_MANY_LIMIT,
                format!(
                    "ChangesManyRequest exceeds maximum of {MAX_CHANGES_MANY_ENTRIES} entries (got {})",
                    request.entries.len()
                ),
            ));
        }
        let entries = request
            .entries
            .into_iter()
            .map(DecodedChangesManyEntry::try_from)
            .collect::<Result<Vec<_>>>()?;
        Ok(Self {
            entries,
            limit: request.limit,
            wait_until_micros: request.wait_until_micros,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(idx: u16) -> proto::ChangesManyEntry {
        let mut id = [0u8; 16];
        id[..2].copy_from_slice(&idx.to_be_bytes());
        proto::ChangesManyEntry {
            database_id: id.to_vec(),
            table: Some(proto::Table {
                schema: "public".into(),
                name: "kv".into(),
            }),
            ranges: vec![proto::ByteRange {
                start: b"a".to_vec(),
                end: Some(b"z".to_vec()),
            }],
            after: 0,
            projection: 0,
        }
    }

    #[test]
    fn changes_many_refuses_1025th_entry_at_decode_with_batch_size_limit() {
        let ok_req = proto::ChangesManyRequest {
            entries: (0..MAX_CHANGES_MANY_ENTRIES as u16).map(entry).collect(),
            limit: 64,
            wait_until_micros: Some(1_000_000),
        };
        let decoded = DecodedChangesMany::try_from(ok_req).unwrap();
        assert_eq!(decoded.entries.len(), MAX_CHANGES_MANY_ENTRIES);

        let too_many = proto::ChangesManyRequest {
            entries: (0..=(MAX_CHANGES_MANY_ENTRIES as u16)).map(entry).collect(),
            limit: 64,
            wait_until_micros: None,
        };
        let err = DecodedChangesMany::try_from(too_many).unwrap_err();
        assert_eq!(
            err.typed_kind(),
            &Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize))
        );
    }

    #[test]
    fn decode_rejects_short_database_id_and_inverted_byte_range() {
        assert!(DecodedDatabaseId::from_wire(&[1, 2, 3]).is_err());
        let bad_range = proto::ByteRange {
            start: b"z".to_vec(),
            end: Some(b"a".to_vec()),
        };
        assert!(DecodedByteRange::try_from(bad_range).is_err());
    }
}
