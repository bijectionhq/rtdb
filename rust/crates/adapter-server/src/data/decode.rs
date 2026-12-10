//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.data.v1` requests (I09-54).

use std::{collections::BTreeSet, num::NonZeroU64};

use rtdb_adapter_api::status::invalid_request_status;
use rtdb_value::{coord::DatabaseId, error::{Anomaly, Code, IncorrectKind, Kind, Result}};
use tonic::Status;

use crate::protocol::verbs::{directory::MAX_HEADS, fields::{require, require_limit}};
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
}
