//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.cell.v1` requests (I09-54).

use std::collections::BTreeSet;

use bytes::Bytes;
use rtdb_adapter_api::status::invalid_request_status;
use rtdb_cell::records::{Db, ScopeRef};
use rtdb_value::coord::{DatabaseId, TerminalCut};
use rtdb_adapter_api::cell::v1 as proto;
use tonic::Status;

use crate::protocol::verbs::{directory::MAX_HEADS, fields::{require, require_limit}};

fn decode_database_id(bytes: &[u8]) -> Result<DatabaseId, Status> {
    DatabaseId::from_slice(bytes).ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
}

/// Up to 1024 distinct database identities in wire order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodedHeadsRequest {
    pub(crate) database_ids: Vec<DatabaseId>,
}

impl TryFrom<&proto::HeadsRequest> for DecodedHeadsRequest {
    type Error = Status;

    fn try_from(request: &proto::HeadsRequest) -> Result<Self, Status> {
        require_limit(
            request.databases.len() <= MAX_HEADS,
            crate::protocol::proto::refusal::LimitKind::BatchSize,
            MAX_HEADS as u64,
            "an adapter heads read names at most 1024 databases",
        )?;
        let mut seen = BTreeSet::new();
        let mut database_ids = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            let id = decode_database_id(&query.database_id)?;
            require(seen.insert(id), "an adapter heads read names each database once")?;
            database_ids.push(id);
        }
        Ok(Self { database_ids })
    }
}

/// A fork-filter opening is addressed by the child database's identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DecodedForkFilterOpeningRequest {
    pub(crate) child_database_id: DatabaseId,
}

impl TryFrom<proto::ForkFilterOpeningRequest> for DecodedForkFilterOpeningRequest {
    type Error = Status;

    fn try_from(request: proto::ForkFilterOpeningRequest) -> Result<Self, Status> {
        Ok(Self {
            child_database_id: decode_database_id(&request.child_database_id)?,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodedSuspend {
    pub(crate) scope: ScopeRef,
    pub(super) retry_key: Bytes,
}

impl TryFrom<&proto::SuspendRequest> for DecodedSuspend {
    type Error = Status;

    fn try_from(request: &proto::SuspendRequest) -> std::result::Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        crate::protocol::verbs::fields::retry_key(&request.retry_key)?;
        Ok(Self { scope, retry_key: request.retry_key.clone() })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct DecodedReadSuspension(pub(crate) ScopeRef);

impl TryFrom<&proto::ReadSuspensionRequest> for DecodedReadSuspension {
    type Error = Status;

    fn try_from(request: &proto::ReadSuspensionRequest) -> std::result::Result<Self, Status> {
        decode_scope(request.scope.as_ref()).map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct DecodedResume {
    pub(crate) scope: ScopeRef,
    pub(super) retry_key: Bytes,
    pub(super) expected: TerminalCut,
}

impl TryFrom<&proto::ResumeRequest> for DecodedResume {
    type Error = Status;

    fn try_from(request: &proto::ResumeRequest) -> std::result::Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        crate::protocol::verbs::fields::retry_key(&request.retry_key)?;
        let expected = request.expected_head.as_ref()
            .filter(|cut| cut.database_id.as_ref() == scope.database_id.0.as_bytes())
            .ok_or_else(|| invalid_request_status("adapter resume requires the expected head of the same database"))?;
        Ok(Self {
            scope,
            retry_key: request.retry_key.clone(),
            expected: TerminalCut { position: expected.position, time_micros: expected.time_micros },
        })
    }
}

fn decode_scope(scope: Option<&proto::ScopeRef>) -> std::result::Result<ScopeRef, Status> {
    let scope = scope.ok_or_else(|| invalid_request_status("adapter request must name its serving scope"))?;
    let database = decode_database_id(&scope.database_id)?;
    let database_id = Db(uuid::Uuid::from_bytes(database.0));
    require(scope.writer_epoch > 0, "adapter scope reference requires an installed writer epoch")?;
    Ok(ScopeRef { database_id, writer_epoch: scope.writer_epoch })
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_adapter_api::data::v1::HeadQuery;

    fn head_query(id: u8) -> HeadQuery {
        HeadQuery { database_id: Bytes::from(vec![id; 16]) }
    }

    #[test]
    fn heads_decode_an_empty_batch_or_distinct_ids_in_request_order() {
        let request = |databases| proto::HeadsRequest { databases, writer_epoch: None };
        assert!(DecodedHeadsRequest::try_from(&request(vec![])).unwrap().database_ids.is_empty());
        assert_eq!(
            DecodedHeadsRequest::try_from(&request(vec![head_query(9), head_query(1)])).unwrap().database_ids,
            [DatabaseId([9; 16]), DatabaseId([1; 16])],
        );
        assert!(DecodedHeadsRequest::try_from(&request(vec![head_query(1), head_query(1)])).is_err());
    }

    #[test]
    fn a_fork_filter_opening_decodes_the_child_identity_and_refuses_a_truncated_id() {
        let request = |width| proto::ForkFilterOpeningRequest { child_database_id: Bytes::from(vec![7; width]), writer_epoch: None };
        let decoded = DecodedForkFilterOpeningRequest::try_from(request(16)).unwrap();
        assert_eq!(decoded.child_database_id, DatabaseId([7; 16]));
        assert!(DecodedForkFilterOpeningRequest::try_from(request(15)).is_err_and(|error| error.code() == tonic::Code::InvalidArgument));
    }
}
