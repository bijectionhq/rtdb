//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.cell.v1` requests (I09-54).

use std::collections::BTreeSet;

use rtdb_value::{coord::DatabaseId, error::{Anomaly, Code, IncorrectKind, Kind, LimitKind, Result}};
use rtdb_adapter_api::cell::v1 as proto;

pub const MAX_HEADS_QUERIES: usize = 1024;

const INVALID_CELL_REQUEST: Code = Code::new(
    "rtdb.cell-api/invalid-request",
    Kind::Incorrect(IncorrectKind::Invalid),
);

const HEADS_LIMIT: Code = Code::new(
    "rtdb.cell-api/heads-limit",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize)),
);

fn decode_database_id(bytes: &[u8]) -> Result<DatabaseId> {
    DatabaseId::from_slice(bytes).ok_or_else(|| {
        Anomaly::from_code(INVALID_CELL_REQUEST, "database_id must be exactly 16 bytes")
    })
}

/// Validated `rtdb.cell.v1.HeadsRequest`: 1..=1024 distinct database identities.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedHeadsRequest {
    pub database_ids: Vec<DatabaseId>,
}

impl TryFrom<proto::HeadsRequest> for DecodedHeadsRequest {
    type Error = Anomaly;

    fn try_from(request: proto::HeadsRequest) -> Result<Self> {
        if request.databases.is_empty() {
            return Err(Anomaly::from_code(
                INVALID_CELL_REQUEST,
                "HeadsRequest requires at least one database query",
            ));
        }
        if request.databases.len() > MAX_HEADS_QUERIES {
            return Err(Anomaly::from_code(
                HEADS_LIMIT,
                format!(
                    "HeadsRequest exceeds maximum of {MAX_HEADS_QUERIES} queries (got {})",
                    request.databases.len()
                ),
            ));
        }
        let mut seen = BTreeSet::new();
        let mut database_ids = Vec::with_capacity(request.databases.len());
        for query in request.databases {
            let id = decode_database_id(&query.database_id)?;
            if !seen.insert(id) {
                return Err(Anomaly::from_code(
                    INVALID_CELL_REQUEST,
                    "HeadsRequest contains duplicate database_id",
                ));
            }
            database_ids.push(id);
        }
        Ok(Self { database_ids })
    }
}

/// Validated `rtdb.cell.v1.ForkFilterOpeningRequest`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedForkFilterOpeningRequest {
    pub child_database_id: DatabaseId,
}

impl TryFrom<proto::ForkFilterOpeningRequest> for DecodedForkFilterOpeningRequest {
    type Error = Anomaly;

    fn try_from(request: proto::ForkFilterOpeningRequest) -> Result<Self> {
        Ok(Self {
            child_database_id: decode_database_id(&request.child_database_id)?,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;
    use rtdb_adapter_api::data::v1::HeadQuery;

    #[test]
    fn heads_request_enforces_distinct_ids_and_1024_limit() {
        let id1 = bytes::Bytes::copy_from_slice(Uuid::from_u128(1).as_bytes());
        let dup = proto::HeadsRequest {
            databases: vec![
                HeadQuery { database_id: id1.clone() },
                HeadQuery { database_id: id1 },
            ],
            writer_epoch: None,
        };
        assert_eq!(DecodedHeadsRequest::try_from(dup).unwrap_err().kind, Kind::Incorrect(IncorrectKind::Invalid)
        );

        let too_many = proto::HeadsRequest {
            databases: (1..=(MAX_HEADS_QUERIES as u128 + 1))
                .map(|n| HeadQuery { database_id: bytes::Bytes::copy_from_slice(Uuid::from_u128(n).as_bytes()) })
                .collect(),
            writer_epoch: None,
        };
        assert_eq!(DecodedHeadsRequest::try_from(too_many).unwrap_err().kind, Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::BatchSize))
        );
    }
}
