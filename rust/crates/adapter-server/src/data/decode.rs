//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use std::{collections::BTreeSet, num::NonZeroU64};

use bytes::Bytes;
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Code, IncorrectKind, Kind, Result}, id::TableRef};
use tonic::Status;

use crate::protocol::verbs::{directory::MAX_HEADS, fields::{require, require_limit, table}};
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DecodedFloorRequest(pub(crate) DatabaseId);

impl TryFrom<proto::RestorableFloorsRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RestorableFloorsRequest) -> std::result::Result<Self, Status> {
        database(&request.database_id).map(Self)
    }
}

impl TryFrom<proto::RetainedFloorRequest> for DecodedFloorRequest {
    type Error = Status;

    fn try_from(request: proto::RetainedFloorRequest) -> std::result::Result<Self, Status> {
        database(&request.database_id).map(Self)
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct CensusQuery {
    pub(crate) database: DatabaseId,
    pub(crate) expected_head_version: NonZeroU64,
}

#[derive(Debug)]
pub(crate) struct DecodedCensusRequest(pub(crate) Vec<CensusQuery>);

impl TryFrom<&proto::LogicalCensusRequest> for DecodedCensusRequest {
    type Error = Status;

    fn try_from(request: &proto::LogicalCensusRequest) -> std::result::Result<Self, Status> {
        const SIZE: &str = "a logical census names 1 to 1024 databases";
        require(!request.databases.is_empty(), SIZE)?;
        require_limit(request.databases.len() <= MAX_HEADS,
            proto::refusal::LimitKind::BatchSize, MAX_HEADS as u64, SIZE)?;
        let mut ids = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            let database = database(&query.database_id)?;
            let expected_head_version = NonZeroU64::new(query.expected_head_version)
                .ok_or_else(|| invalid_request_status("a logical census names a positive head version"))?;
            require(ids.insert(database), "a logical census names each database once")?;
            queries.push(CensusQuery { database, expected_head_version });
        }
        Ok(Self(queries))
    }
}

/// Footprint lookup preserves a malformed identity in its own refusal entry.
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum FootprintQuery {
    Database(DatabaseId),
    InvalidIdentity(Bytes),
}

#[derive(Debug)]
pub(crate) struct DecodedFootprintRequest(pub(crate) Vec<FootprintQuery>);

impl TryFrom<&proto::RetainedFootprintRequest> for DecodedFootprintRequest {
    type Error = Status;

    fn try_from(request: &proto::RetainedFootprintRequest) -> std::result::Result<Self, Status> {
        require_limit(request.databases.len() <= MAX_HEADS,
            proto::refusal::LimitKind::BatchSize, MAX_HEADS as u64, "a retained footprint read names at most 1024 databases")?;
        let mut ids = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            require(ids.insert(query.database_id.as_ref()), "a retained footprint read names each database once")?;
            let database = DatabaseId::from_slice(&query.database_id)
                .map_or_else(|| FootprintQuery::InvalidIdentity(query.database_id.clone()), FootprintQuery::Database);
            queries.push(database);
        }
        Ok(Self(queries))
    }
}

#[derive(Debug)]
pub(crate) struct PendingDueRange {
    pub(crate) table: Option<TableRef>,
    pub(crate) start: Bytes,
    pub(crate) end: Option<Bytes>,
}

impl TryFrom<proto::KeyRange> for PendingDueRange {
    type Error = Status;

    fn try_from(range: proto::KeyRange) -> std::result::Result<Self, Status> {
        let table = range.table.map(|wire| -> std::result::Result<_, Status> {
            table(Some(&wire))?;
            Ok(TableRef::new(wire.schema, wire.name))
        }).transpose()?;
        require(range.end.as_ref().is_none_or(|end| range.start < *end),
            "adapter key range must have increasing endpoints")?;
        Ok(Self { table, start: range.start, end: range.end })
    }
}

#[derive(Debug)]
pub(crate) struct DecodedPendingRowDues {
    pub(crate) database: DatabaseId,
    pub(crate) range: Option<PendingDueRange>,
    pub(crate) continuation: Option<Bytes>,
    pub(crate) limit: usize,
}

impl TryFrom<proto::PendingRowDuesRequest> for DecodedPendingRowDues {
    type Error = Status;

    fn try_from(request: proto::PendingRowDuesRequest) -> std::result::Result<Self, Status> {
        let database = database(&request.database_id)?;
        let range = request.range.map(PendingDueRange::try_from).transpose()?;
        require_limit(request.limit <= 128, proto::refusal::LimitKind::PageSize, 128, "invalid pending row due page size")?;
        require(request.continuation.as_ref().is_none_or(|bytes| !bytes.is_empty() && bytes.len() <= 256),
            "invalid pending row due continuation")?;
        let limit = if request.limit == 0 { 64 } else { request.limit as usize };
        Ok(Self { database, range, continuation: request.continuation, limit })
    }
}

fn database(bytes: &[u8]) -> std::result::Result<DatabaseId, Status> {
    DatabaseId::from_slice(bytes).ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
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

    #[test]
    fn both_floor_requests_decode_the_database_identity() {
        let database_id = [11; 16].to_vec().into();
        let retained = proto::RetainedFloorRequest { database_id, ..Default::default() };
        assert_eq!(DecodedFloorRequest::try_from(retained).unwrap().0, DatabaseId([11; 16]));
        let restorable = proto::RestorableFloorsRequest { database_id: vec![7; 15].into(), ..Default::default() };
        assert_eq!(DecodedFloorRequest::try_from(restorable).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn pending_dues_decode_the_table_and_half_open_range() {
        let mut request = proto::PendingRowDuesRequest {
            database_id: Bytes::from_static(&[8; 16]),
            range: Some(proto::KeyRange {
                table: Some(proto::Table { schema: "app".into(), name: "leases".into() }),
                start: Bytes::from_static(b"a"),
                end: Some(Bytes::from_static(b"c")),
            }),
            ..Default::default()
        };
        let decoded = DecodedPendingRowDues::try_from(request.clone()).unwrap();
        assert_eq!(decoded.database, DatabaseId([8; 16]));
        assert_eq!(decoded.limit, 64);
        let range = decoded.range.unwrap();
        assert_eq!(range.table, Some(TableRef::new("app", "leases")));
        assert_eq!(range.start.as_ref(), b"a");
        assert_eq!(range.end.as_deref(), Some(b"c".as_slice()));
        request.range.as_mut().unwrap().end = Some(Bytes::from_static(b"a"));
        assert_eq!(DecodedPendingRowDues::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
