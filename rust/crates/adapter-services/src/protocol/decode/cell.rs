//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.cell.v1` requests (I09-54).

use std::{collections::BTreeSet, sync::LazyLock, time::Duration};

use bytes::Bytes;
use prost::Message as _;
use rtdb_cell::lifecycle::placement::PlacedCreate;
use rtdb_cell_registers::{name::DatabaseName, pool_class::PoolClass, records::{DropCoverage, DropStatement, RestoreBasis, RestoreStatement}};
use rtdb_adapter_api::carried::{self, RestoreForm};
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_cell_registers::records::{
    Cell, Db, ForkSource, MAX_CURSOR_FIELD_BYTES, Pool, RoutePosition, ScopeRef, TerminalSealEvidenceRecord,
};
use rtdb_seal_history::HistoryStart;
use rtdb_log::{feed_key::FeedInterval, writer_seal::WriterSeal};
use rtdb_pool_feed::FeedPosition;
use rtdb_value::{coord::{DatabaseId, TerminalCut, Version}, error::Anomaly, id::TableRef};
use rtdb_wire::told::{cut::{Named, NamedForm, named_of}, field::{Refused, present}, reach::limit_of};
use tonic::Status;

use super::cell_step::{
    SelectorPlacesCheck, attach_route_name_valid, check_selector_places, confirm_scopes_nonempty,
    lifecycle_mode_admitted,
    pool_watch_follow_within, restore_chain_marker_valid, route_wait_clamped,
    scope_writer_epoch_valid, seal_history_genesis_within, seal_terminal_successor_nil_order,
    split_child_distinct, writer_continuation_restored_valid,
};
use super::order_step::{
    CursorFault, SealBytes, cursor_fault, ends_a_parent,
    is_inline_seal, reservation_pair, splits,
};
use crate::protocol::proto;
use crate::protocol::fields::{Bound, MAX_HEADS, admit_page_limit, require, require_at_most, require_pair, require_token, retry_key};

fn decode_database_id(bytes: &[u8]) -> Result<DatabaseId, Status> {
    DatabaseId::from_slice(bytes).ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
}

/// Up to 1024 distinct database identities in wire order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedHeadsRequest {
    pub queries: Vec<HeadQuery>,
    pub challenge: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct HeadQuery {
    pub database: DatabaseId,
    pub incarnation_name: Option<DatabaseName>,
}

impl From<DatabaseId> for HeadQuery {
    fn from(database: DatabaseId) -> Self { Self { database, incarnation_name: None } }
}

#[cfg(test)]
impl DecodedHeadsRequest {
    pub fn unchallenged(queries: Vec<HeadQuery>) -> Self { Self { queries, challenge: None } }
}

impl TryFrom<&proto::HeadsRequest> for DecodedHeadsRequest {
    type Error = Status;

    fn try_from(request: &proto::HeadsRequest) -> Result<Self, Status> {
        require_at_most(request.databases.len(), MAX_HEADS, crate::protocol::proto::refusal::LimitKind::BatchSize, "an adapter heads read names at most 1024 databases")?;
        let mut seen = BTreeSet::new();
        let mut queries = Vec::with_capacity(request.databases.len());
        for query in &request.databases {
            let id = decode_database_id(&query.database_id)?;
            require(seen.insert(id), "an adapter heads read names each database once")?;
            let incarnation_name = query.incarnation_name.as_deref().map(DatabaseName::parse).transpose()
                .map_err(|error| invalid_request_status(error.to_string()))?;
            queries.push(HeadQuery { database: id, incarnation_name });
        }
        let challenge = request.challenge.as_deref().map(<[u8; 32]>::try_from).transpose()
            .map_err(|_| invalid_request_status("The challenge of an adapter heads read has 32 bytes"))?;
        Ok(Self { queries, challenge })
    }
}

/// A single database addressed by the directory.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedDirectoryDatabase(pub DatabaseId);

impl TryFrom<proto::ServingScopeRequest> for DecodedDirectoryDatabase {
    type Error = Status;

    fn try_from(request: proto::ServingScopeRequest) -> Result<Self, Status> {
        decode_database_id(&request.database_id).map(Self)
    }
}

pub struct DecodedRoute {
    pub database: DatabaseId,
}

impl TryFrom<proto::RouteRequest> for DecodedRoute {
    type Error = Status;

    fn try_from(request: proto::RouteRequest) -> Result<Self, Status> {
        let database = decode_database_id(&request.database_id)?;
        Ok(Self { database })
    }
}


/// A question for the end of a database, which was born with `birth_key`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDatabaseEnd {
    pub database: DatabaseId,
    pub birth_key: Vec<u8>,
    pub challenge: [u8; 32],
}

impl TryFrom<proto::DatabaseEndRequest> for DecodedDatabaseEnd {
    type Error = Status;

    fn try_from(request: proto::DatabaseEndRequest) -> Result<Self, Status> {
        let database = decode_database_id(&request.database_id)?;
        let bound = rtdb_log::feed_key::MAX_FEED_KEY;
        require_at_most(request.birth_key.len(), bound, proto::refusal::LimitKind::FeedKeyBytes, "the birth key is too long")?;
        let challenge = <[u8; 32]>::try_from(request.challenge.as_ref())
            .map_err(|_| invalid_request_status("The challenge of a question for the end of a database has 32 bytes"))?;
        Ok(Self { database, birth_key: rtdb_log::feed_key::at_birth(&request.birth_key, database.uuid()), challenge })
    }
}

/// The writer that a caller knew, in the incarnation that the restore at `restored_at` opened. Absent means the birth.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedWriterContinuation {
    pub scope: ScopeRef,
    pub restored_at: Option<u64>,
}

impl TryFrom<proto::WriterContinuationRequest> for DecodedWriterContinuation {
    type Error = Status;

    fn try_from(request: proto::WriterContinuationRequest) -> Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        require(
            writer_continuation_restored_valid(request.restored_at.is_some(), request.restored_at.unwrap_or(0)),
            "a restore's log position is positive",
        )?;
        Ok(Self { scope, restored_at: request.restored_at })
    }
}

/// A nonempty batch of distinct database identities in wire order.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedConfirmScopes(pub Vec<DatabaseId>);

impl TryFrom<proto::ConfirmScopesRequest> for DecodedConfirmScopes {
    type Error = Status;

    fn try_from(request: proto::ConfirmScopesRequest) -> Result<Self, Status> {
        const MESSAGE: &str = "Confirm scopes requires 1 to 1024 distinct database ids";
        require_at_most(request.database_ids.len(), MAX_HEADS, crate::protocol::proto::refusal::LimitKind::BatchSize, MESSAGE)?;
        require(confirm_scopes_nonempty(request.database_ids.len()), MESSAGE)?;
        let mut seen = BTreeSet::new();
        let mut database_ids = Vec::with_capacity(request.database_ids.len());
        for bytes in request.database_ids {
            let id = DatabaseId::from_slice(&bytes).ok_or_else(|| invalid_request_status(MESSAGE))?;
            require(seen.insert(id), MESSAGE)?;
            database_ids.push(id);
        }
        Ok(Self(database_ids))
    }
}

pub struct DecodedRouteChanges {
    pub pool: Pool,
    pub after: RoutePosition,
    pub wait: Duration,
    pub limit: usize,
}

impl TryFrom<proto::RouteChangesRequest> for DecodedRouteChanges {
    type Error = Status;

    fn try_from(request: proto::RouteChangesRequest) -> Result<Self, Status> {
        let pool = route_pool(request.pool.as_deref())?;
        let limit = route_limit(request.limit, "invalid route changes page size")?;
        let wait = Duration::from_millis(route_wait_clamped(
            request.wait_millis,
            crate::protocol::fields::MAX_READ_WAIT.as_millis() as u64,
        ));
        Ok(Self { pool, after: RoutePosition(request.after), wait, limit })
    }
}

pub struct DecodedRouteSnapshot {
    pub pool: Pool,
    pub continuation: Option<Bytes>,
    pub limit: usize,
}

// Route snapshots carry a full register key, including the cell and pool, and encode that selection again.
static ROUTE_SNAPSHOT_CURSOR_BYTES: LazyLock<usize> = LazyLock::new(|| {
    let name = "x".repeat(MAX_CURSOR_FIELD_BYTES);
    proto::RouteSnapshotCursor { cell: name.clone(), pool: name.clone(), after: name, position: u64::MAX }.encoded_len()
});

impl TryFrom<proto::RouteSnapshotRequest> for DecodedRouteSnapshot {
    type Error = Status;

    fn try_from(request: proto::RouteSnapshotRequest) -> Result<Self, Status> {
        let pool = route_pool(request.pool.as_deref())?;
        let limit = route_limit(request.limit, "invalid route snapshot page size")?;
        require_token(request.continuation.as_ref(), *ROUTE_SNAPSHOT_CURSOR_BYTES, "invalid route snapshot continuation")?;
        Ok(Self { pool, continuation: request.continuation, limit })
    }
}

fn route_pool(pool: Option<&str>) -> Result<Pool, Status> {
    let invalid = || invalid_request_status("adapter route read requires a data pool");
    rtdb_cell_registers::pool_name::data_pool(pool.ok_or_else(invalid)?).map_err(|_| invalid())
}

fn route_limit(limit: u32, message: &'static str) -> Result<usize, Status> {
    admit_page_limit(limit, 256, 1024, message)
}

pub struct DecodedSealsAfter {
    pub database: DatabaseId,
    pub through: TerminalCut,
    pub start: Result<HistoryStart<WriterSeal>, crate::protocol::seal_evidence::SealRefused>,
}

impl TryFrom<proto::SealsAfterRequest> for DecodedSealsAfter {
    type Error = Status;

    fn try_from(request: proto::SealsAfterRequest) -> Result<Self, Status> {
        use crate::protocol::seal_evidence::SealRefused;
        use rtdb_log::physical::{Lsn, SegmentId};
        use proto::seals_after_request::Start;

        let database = decode_database_id(&request.database_id)?;
        let through = present("through", request.through).map_err(field_refused)?.told().map_err(field_refused)?;
        require(through.database == database.0, "seal history cut names another database")?;
        let start = match request.start.ok_or_else(|| invalid_request_status("missing seal history anchor"))? {
            Start::After(after) => {
                require(is_inline_seal(seal_bytes(&after), rtdb_log::physical::BATCH_SEAL_BYTES),
                    "seal history requires a batch seal with inline genesis")?;
                crate::protocol::seal_evidence::decode(&after).and_then(|(genesis, seal)| {
                    let seal = seal.ok_or(SealRefused::Malformed)?;
                    Ok(HistoryStart::After(WriterSeal { genesis, seal: Some(seal) }))
                })
            }
            Start::Genesis(genesis) => {
                let invalid = || invalid_request_status("invalid seal history genesis anchor");
                let [id, chain] = genesis.opening().ok_or_else(invalid)?;
                let segment = SegmentId(u128::from_be_bytes(id.try_into().map_err(|_| invalid())?));
                let chain = chain.try_into().map_err(|_| invalid())?;
                require(seal_history_genesis_within(genesis.position, through.position), "invalid seal history genesis anchor")?;
                Ok(HistoryStart::Genesis { segment, chain, position: Lsn(genesis.position) })
            }
        };
        Ok(Self {
            database,
            through: TerminalCut { position: through.position, time_micros: through.time_micros },
            start,
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedRestoreChain {
    pub database: DatabaseId,
    pub from_marker: Option<std::num::NonZeroU64>,
}

impl TryFrom<proto::RestoreChainRequest> for DecodedRestoreChain {
    type Error = Status;

    fn try_from(request: proto::RestoreChainRequest) -> Result<Self, Status> {
        let database = decode_database_id(&request.database_id)?;
        require(
            restore_chain_marker_valid(request.from_marker.is_some(), request.from_marker.unwrap_or(0)),
            "restore chain from_marker must be nonzero",
        )?;
        let from_marker = request.from_marker.and_then(std::num::NonZeroU64::new);
        Ok(Self { database, from_marker })
    }
}

#[derive(Debug, PartialEq, Eq)]
pub struct DecodedFeedPosition {
    pub pool: Pool,
    pub intervals: Vec<FeedInterval>,
}

impl TryFrom<proto::FeedPositionRequest> for DecodedFeedPosition {
    type Error = Status;

    fn try_from(request: proto::FeedPositionRequest) -> Result<Self, Status> {
        crate::protocol::fields::pool_feed_scope(&request.pool, &request.intervals)?;
        Ok(Self {
            pool: Pool::new(request.pool),
            intervals: request.intervals.iter().map(feed_interval).collect(),
        })
    }
}

pub(crate) fn feed_interval(interval: &proto::FeedKeyInterval) -> FeedInterval {
    FeedInterval { start: interval.start.to_vec(), end: interval.end.as_ref().map(|end| end.to_vec()) }
}

#[derive(Debug)]
pub struct DecodedWatchPosition {
    pub cell: Cell,
    pub intervals: Vec<FeedInterval>,
    pub cursor: Option<FeedPosition>,
}

impl DecodedWatchPosition {
    pub fn decode(pool: &str, position: &proto::PoolWatchPosition) -> Result<Self, Status> {
        let cursor = crate::protocol::fields::pool_watch_position(pool, position)?;
        Ok(Self {
            cell: Cell::new(position.cell.clone()),
            intervals: position.intervals.iter().map(feed_interval).collect(),
            cursor,
        })
    }
}

#[derive(Debug)]
pub struct PoolWatchSelection {
    pub pool: Pool,
    pub intervals: Vec<FeedInterval>,
    pub prior: Option<DecodedWatchPosition>,
}

/// The most databases that one pool feed is asked to follow by id. Their heads cost at most this many reads a period.
const MAX_FOLLOWED_BY_ID: usize = 1024;

#[derive(Debug)]
pub struct DecodedPoolWatch {
    pub feed: PoolWatchSelection,
    pub databases: Vec<proto::PoolWatchDatabaseCursor>,
    /// The databases to follow from the start, without a cursor's evidence.
    pub follow: BTreeSet<uuid::Uuid>,
}

fn seal_bytes(sent: &proto::SealEvidence) -> SealBytes {
    let [id, genesis, seal] = sent.batch_fields().unwrap_or([&[]; 3]);
    SealBytes { genesis: genesis.len(), segment: id.len(), seal: seal.len() }
}

impl TryFrom<proto::PoolWatchRequest> for DecodedPoolWatch {
    type Error = Status;

    fn try_from(request: proto::PoolWatchRequest) -> Result<Self, Status> {
        crate::protocol::fields::pool_feed_scope(&request.pool, &request.intervals)?;
        let prior = request.position.as_ref().map(|position| DecodedWatchPosition::decode(&request.pool, position))
            .transpose()?;
        let mut ids = BTreeSet::new();
        for cursor in &request.databases {
            let database_id = decode_database_id(&cursor.database_id)?;
            require(ids.insert(database_id), "adapter pool watch repeats a database cursor")?;
            for cut in cursor.committed.iter().chain(cursor.head.as_ref().and_then(|head| head.cut.as_ref())) {
                cut.told().map_err(field_refused)?;
            }
            let last = cursor.last.as_ref().map(seal_bytes);
            if let Some(fault) = cursor_fault(cursor.head.is_some(), last, rtdb_log::physical::BATCH_SEAL_BYTES) {
                return Err(invalid_request_status(match fault {
                    CursorFault::NoEvidence => "adapter pool watch database cursor has no evidence",
                    CursorFault::Seal => "adapter pool watch requires the cursor seal and inline genesis",
                }));
            }
        }
        require(pool_watch_follow_within(request.follow.len(), MAX_FOLLOWED_BY_ID), "adapter pool watch follows at most 1024 databases by id")?;
        let mut follow = BTreeSet::new();
        for database in &request.follow {
            require(follow.insert(decode_database_id(database)?.uuid()), "adapter pool watch repeats a followed database")?;
        }
        Ok(Self {
            follow,
            feed: PoolWatchSelection {
                pool: Pool::new(request.pool),
                intervals: request.intervals.iter().map(feed_interval).collect(),
                prior,
            },
            databases: request.databases,
        })
    }
}

pub(crate) fn capability_key(key: &proto::CapabilityKey) -> rtdb_value::error::Result<rtdb_domain::tenant::PrincipalIdentity> {
    Ok(rtdb_domain::tenant::PrincipalIdentity::CapabilityKey {
        cell: rtdb_domain::names::CellName::try_from(key.cell.clone())?,
        key_digest: key.key_digest[..].try_into().map_err(|_| invalid_key())?,
    })
}

fn invalid_key() -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(
        rtdb_domain::tenant::INVALID_TENANT_SELECTOR, "An audience names each capability key once, by its Cell and its 32-byte digest",
    )
}

#[derive(Debug)]
pub enum LifecycleDecodeError {
    Malformed(Status),
    Invalid { database: Db, error: Anomaly },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDrop {
    pub scope: ScopeRef,
    pub retry_key: Bytes,
    pub caller_label: Bytes,
    pub statement: DropStatement,
    pub owed_counters_abandoned: bool,
}

/// The statement of a Drop order. An order that has none, or an incomplete one, is refused: silence is not a statement.
/// Whether it names the database that the order drops is decided where the order is accepted (`DropBasis::ordered`).
pub fn drop_statement(wire: Option<rtdb_wire::disposal::v1::DropStatement>) -> Result<DropStatement, Status> {
    use rtdb_wire::told::disposal::{Coverage, Statement, statement_of};

    let wire = wire.ok_or_else(|| invalid_request_status("A Drop carries the statement of the owner of the database"))?;
    let form = carried::statement(&wire);
    let Statement { dropped, listed, restore, coverage } = statement_of(form).map_err(field_refused)?;
    let id = |bytes| Db(uuid::Uuid::from_bytes(bytes));
    let coverage = match coverage {
        Coverage::Family { statement, fence_version } => DropCoverage::Family { statement, fence_version: fence_version.map(Version) },
        Coverage::TargetOnly => DropCoverage::TargetOnly,
        Coverage::EndedBranch { parent } => DropCoverage::EndedBranch { parent: id(parent) },
    };
    Ok(DropStatement { dropped: id(dropped), listed: id(listed), restore, coverage })
}

fn lifecycle_mode(told: i32) -> Option<proto::LifecycleMode> {
    let parsed = proto::LifecycleMode::try_from(told).ok();
    let is_unspec = parsed == Some(proto::LifecycleMode::Unspecified);
    parsed.filter(|_| lifecycle_mode_admitted(true, is_unspec))
}

/// The cut that an order names in `field`, which is one of `database`. An order that leaves out the position is refused.
fn named_cut(field: &'static str, wire: Option<&proto::NamedCut>, database: Db) -> Result<TerminalCut, Status> {
    let refused = |refused: Refused| invalid_request_status(format!("{field}: {refused}"));
    let wire = present(field, wire).map_err(field_refused)?;
    let form = NamedForm { database: &wire.database_id, position: wire.position, time_micros: wire.time_micros };
    let Named { position, time_micros, .. } = named_of(form, *database.0.as_bytes()).map_err(refused)?;
    Ok(TerminalCut { position, time_micros })
}

impl TryFrom<proto::DropRequest> for DecodedDrop {
    type Error = Status;

    fn try_from(request: proto::DropRequest) -> Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        let bound = rtdb_cell_registers::records::MAX_DROP_CALLER_LABEL_BYTES;
        require_at_most(request.caller_label.len(), bound, proto::refusal::LimitKind::CallerLabelBytes, "drop caller label exceeds 256 bytes")?;
        retry_key(&request.retry_key)?;
        let statement = drop_statement(request.statement)?;
        Ok(Self {
            scope, retry_key: request.retry_key, caller_label: request.caller_label, statement,
            owed_counters_abandoned: request.owed_counters_abandoned,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRestore {
    pub custody_edep: Option<u64>,
    pub scope: ScopeRef,
    pub target: TerminalCut,
    pub retry_key: Bytes,
    pub statement: RestoreStatement,
    pub mode: Option<proto::LifecycleMode>,
}

impl TryFrom<proto::RestoreRequest> for DecodedRestore {
    type Error = LifecycleDecodeError;

    fn try_from(request: proto::RestoreRequest) -> Result<Self, Self::Error> {
        use LifecycleDecodeError::{Invalid, Malformed};
        let scope = decode_scope(request.scope.as_ref()).map_err(Malformed)?;
        let RestoreForm { to, fence_cut, retry_key: own_key, suspension_retry_key } = carried::restore(&request);
        let target = named_cut("to", to, scope.database_id).map_err(Malformed)?;
        retry_key(own_key).map_err(Malformed)?;
        retry_key(suspension_retry_key).map_err(Malformed)?;
        let suspension_retry_key = suspension_retry_key.to_vec();
        let fence = named_cut("fence_cut", fence_cut, scope.database_id).map_err(Malformed)?;
        let statement = RestoreStatement {
            restored: scope.database_id,
            basis: RestoreBasis::Suspension { writer_epoch: scope.writer_epoch, retry_key: suspension_retry_key, fence },
        };
        let mode = lifecycle_mode(request.mode);
        Ok(Self {
            scope,
            target,
            custody_edep: request.custody_edep,
            retry_key: request.retry_key,
            statement,
            mode,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedSuspend {
    pub scope: ScopeRef,
    pub retry_key: Bytes,
}

impl TryFrom<&proto::SuspendRequest> for DecodedSuspend {
    type Error = Status;

    fn try_from(request: &proto::SuspendRequest) -> std::result::Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        crate::protocol::fields::retry_key(&request.retry_key)?;
        Ok(Self { scope, retry_key: request.retry_key.clone() })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedReadSuspension(pub ScopeRef);

impl TryFrom<&proto::ReadSuspensionRequest> for DecodedReadSuspension {
    type Error = Status;

    fn try_from(request: &proto::ReadSuspensionRequest) -> std::result::Result<Self, Status> {
        decode_scope(request.scope.as_ref()).map(Self)
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedResume {
    pub scope: ScopeRef,
    pub retry_key: Bytes,
    /// The retry key of the Suspend that began the suspension of `scope`.
    pub suspension_retry_key: Bytes,
    pub expected: TerminalCut,
}

impl TryFrom<&proto::ResumeRequest> for DecodedResume {
    type Error = Status;

    fn try_from(request: &proto::ResumeRequest) -> std::result::Result<Self, Status> {
        let scope = decode_scope(request.scope.as_ref())?;
        crate::protocol::fields::retry_key(&request.retry_key)?;
        crate::protocol::fields::retry_key(&request.suspension_retry_key)?;
        let expected = named_cut("expected_head", request.expected_head.as_ref(), scope.database_id)?;
        Ok(Self {
            scope,
            retry_key: request.retry_key.clone(),
            suspension_retry_key: request.suspension_retry_key.clone(),
            expected,
        })
    }
}

fn decode_scope(scope: Option<&proto::ScopeRef>) -> std::result::Result<ScopeRef, Status> {
    let scope = scope.ok_or_else(|| invalid_request_status("adapter request must name its serving scope"))?;
    let database = decode_database_id(&scope.database_id)?;
    let database_id = Db(uuid::Uuid::from_bytes(database.0));
    require(scope_writer_epoch_valid(scope.writer_epoch), "adapter scope reference requires an installed writer epoch")?;
    Ok(ScopeRef { database_id, writer_epoch: scope.writer_epoch })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_route_snapshot_continuation_can_repeat_long_cell_and_pool_names() {
        use prost::Message as _;

        let cell = "c".repeat(300);
        let pool = "p".repeat(300);
        let after = rtdb_cell_records::records::ControlFamily::RoutePoolReference
            .key(&cell, &[&pool, "00000000000000000000000000000001", "1"]).unwrap().into_string();
        let cursor = proto::RouteSnapshotCursor { cell, pool: pool.clone(), after, position: u64::MAX };
        let bytes = Bytes::from(cursor.encode_to_vec());
        assert!(bytes.len() > 1024);
        let request = proto::RouteSnapshotRequest {
            pool: Some(pool), limit: 1, continuation: Some(bytes),
        };
        let decoded = DecodedRouteSnapshot::try_from(request).unwrap();
        assert_eq!(proto::RouteSnapshotCursor::decode(decoded.continuation.unwrap()).unwrap(), cursor);
    }

    use rtdb_adapter_api::data::v1::HeadQuery;

    #[test]
    fn legacy_drop_without_a_scope_is_refused() {
        use prost::Message as _;

        let mut legacy = vec![0x0a, 16];
        legacy.extend_from_slice(&[1; 16]);
        legacy.extend_from_slice(&[0x12, 16]);
        legacy.extend_from_slice(&[2; 16]);
        let request = proto::DropRequest::decode(legacy.as_slice()).unwrap();
        assert_eq!(DecodedDrop::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn drop_carries_the_admitted_writer_epoch_caller_label_and_statement() {
        use rtdb_wire::disposal::v1::drop_statement::{Coverage, EndedBranch, Family};

        let label = Bytes::from_static(&[0, 255]);
        let mut request = proto::DropRequest {
            scope: Some(proto::ScopeRef { database_id: Bytes::from_static(&[3; 16]), writer_epoch: 7 }),
            retry_key: Bytes::from_static(&[9; 16]),
            caller_label: label.clone(),
            statement: None,
            owed_counters_abandoned: true,
        };
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "an order without a statement drops nothing");
        let family = Coverage::Family(Family { statement_digest: vec![4; 32], fence_version: Some(40) });
        let stated = |dropped, coverage| Some(rtdb_wire::disposal::v1::DropStatement {
            dropped_database_id: dropped, listed_database_id: vec![2; 16], hidden_restore_id: None, coverage,
        });
        request.statement = stated(Vec::new(), Some(family.clone()));
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "a statement that names no dropped database drops nothing");
        request.statement = stated(vec![3; 16], Some(family.clone()));
        request.statement.as_mut().unwrap().listed_database_id.clear();
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "a statement that names no database of the owner's records drops nothing");
        request.statement = stated(vec![3; 16], None);
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().message(), "statement.coverage is missing",
            "a statement that does not say what it covers drops nothing");
        for digest in [vec![], vec![4; 31]] {
            request.statement = stated(vec![3; 16], Some(Coverage::Family(Family { statement_digest: digest, fence_version: Some(40) })));
            assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
                "a statement that is named by half is none");
        }
        request.statement = stated(vec![3; 16], Some(family));
        let decoded = DecodedDrop::try_from(request.clone()).unwrap();
        assert_eq!(decoded.statement, DropStatement {
            dropped: Db(uuid::Uuid::from_bytes([3; 16])), listed: Db(uuid::Uuid::from_bytes([2; 16])), restore: None,
            coverage: DropCoverage::Family { statement: [4; 32], fence_version: Some(Version(40)) },
        });
        assert_eq!(decoded.scope, ScopeRef { database_id: Db(uuid::Uuid::from_bytes([3; 16])), writer_epoch: 7 });
        request.statement.as_mut().unwrap().hidden_restore_id = Some(vec![9; 32]);
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap().statement.restore, Some([9; 32]));
        for cut in [vec![], vec![9; 31]] {
            request.statement.as_mut().unwrap().hidden_restore_id = Some(cut);
            assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
                "a restore that is named by half is not one that nobody named");
        }
        assert!(decoded.owed_counters_abandoned);
        assert_eq!(decoded.retry_key, request.retry_key);
        assert_eq!(decoded.caller_label, label);
        let ended = |parent_database_id| Some(Coverage::EndedBranch(EndedBranch { parent_database_id }));
        request.statement = stated(vec![3; 16], ended(vec![4; 16]));
        let id = |byte| Db(uuid::Uuid::from_bytes([byte; 16]));
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap().statement,
            DropStatement { dropped: id(3), listed: id(2), restore: None, coverage: DropCoverage::EndedBranch { parent: id(4) } });
        request.statement = stated(vec![3; 16], ended(vec![]));
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument);
        request.statement = stated(vec![3; 16], ended(vec![4; 16]));
        request.scope.as_mut().unwrap().writer_epoch = 0;
        assert_eq!(DecodedDrop::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn route_feed_decode_preserves_the_pool_cursor_and_bounds_the_wait() {
        let changes = DecodedRouteChanges::try_from(proto::RouteChangesRequest {
            pool: Some("inventory".into()), after: 12, limit: 0, wait_millis: u32::MAX,
        }).unwrap();
        assert_eq!(changes.pool.as_str(), "inventory");
        assert_eq!(changes.after, RoutePosition(12));
        assert_eq!(changes.wait, crate::protocol::fields::MAX_READ_WAIT);
        assert_eq!(changes.limit, 256);
        let invalid = DecodedRouteSnapshot::try_from(proto::RouteSnapshotRequest {
            pool: Some("inventory".into()), limit: 1025, continuation: None,
        });
        assert!(matches!(invalid, Err(status) if status.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn feed_position_preserves_interval_order_and_refuses_duplicate_ranges() {
        let open = proto::FeedKeyInterval { start: Bytes::from_static(&[0x90]), end: None };
        let bounded = proto::FeedKeyInterval { start: Bytes::new(), end: Some(Bytes::from_static(&[0x80])) };
        let mut request = proto::FeedPositionRequest {
            pool: "inventory".to_owned(), intervals: vec![open.clone(), bounded], writer_epoch: None,
        };
        let decoded = DecodedFeedPosition::try_from(request.clone()).unwrap();
        assert_eq!(decoded.pool.as_str(), "inventory");
        assert_eq!(decoded.intervals, [
            FeedInterval { start: vec![0x90], end: None },
            FeedInterval { start: Vec::new(), end: Some(vec![0x80]) },
        ]);
        request.intervals.push(open);
        assert_eq!(DecodedFeedPosition::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    fn head_query(id: u8) -> HeadQuery {
        HeadQuery { database_id: Bytes::from(vec![id; 16]), incarnation_name: None }
    }

    #[test]
    fn heads_decode_an_empty_batch_or_distinct_ids_in_request_order() {
        let request = |databases| proto::HeadsRequest { databases, writer_epoch: None, challenge: None };
        assert!(DecodedHeadsRequest::try_from(&request(vec![])).unwrap().queries.is_empty());
        assert_eq!(
            DecodedHeadsRequest::try_from(&request(vec![head_query(9), head_query(1)])).unwrap().queries.into_iter().map(|query| query.database).collect::<Vec<_>>(),
            [DatabaseId([9; 16]), DatabaseId([1; 16])],
        );
        assert!(DecodedHeadsRequest::try_from(&request(vec![head_query(1), head_query(1)])).is_err());
    }

    #[test]
    fn a_question_for_the_end_of_a_database_needs_a_challenge_and_means_the_id_by_an_empty_birth_key() {
        let decode = |birth_key: Vec<u8>, challenge: usize| DecodedDatabaseEnd::try_from(proto::DatabaseEndRequest {
            database_id: Bytes::from(vec![1; 16]), birth_key: birth_key.into(), challenge: Bytes::from(vec![7; challenge]),
        });
        let asked = decode(Vec::new(), 32).unwrap();
        assert_eq!((asked.birth_key, asked.challenge), (vec![1; 16], [7; 32]));
        assert_eq!(decode(b"birth-key".to_vec(), 32).unwrap().birth_key, b"birth-key");
        for length in [0, 31, 33] {
            assert_eq!(decode(Vec::new(), length).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        assert!(decode(vec![0; rtdb_log::feed_key::MAX_FEED_KEY], 32).is_ok());
        decode(vec![0; rtdb_log::feed_key::MAX_FEED_KEY + 1], 32).unwrap_err();
    }

    #[test]
    fn the_challenge_of_a_heads_read_has_32_bytes_or_is_absent() {
        let challenge = |bytes: Option<usize>| DecodedHeadsRequest::try_from(&proto::HeadsRequest {
            databases: vec![head_query(1)], writer_epoch: None, challenge: bytes.map(|length| Bytes::from(vec![7; length])),
        });
        assert_eq!(challenge(None).unwrap().challenge, None);
        assert_eq!(challenge(Some(32)).unwrap().challenge, Some([7; 32]));
        for length in [0, 31, 33] {
            assert_eq!(challenge(Some(length)).unwrap_err().code(), tonic::Code::InvalidArgument);
        }
    }

}
