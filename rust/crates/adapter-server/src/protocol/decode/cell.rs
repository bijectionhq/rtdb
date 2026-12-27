//! Parse-don't-validate `TryFrom<proto>` decoders for `rtdb.cell.v1` requests (I09-54).

use std::{collections::BTreeSet, sync::LazyLock, time::Duration};

use bytes::Bytes;
use prost::Message as _;
use rtdb_cell::lifecycle::placement::PlacedCreate;
use rtdb_cell_records::{name::DatabaseName, pool_class::PoolClass, records::{ForkRetryKey, HoldDecision, HoldStatement, RestoreBasis, RestoreStatement}};
use rtdb_history::lineage::{AdmittedDigest, BirthStatement, DatabaseClass, ForkPurpose};
use rtdb_adapter_api::carried::{self, ForkForm, IdsForm, RestoreForm, SealForm};
use rtdb_adapter_api::status::{field_refused, invalid_request_status};
use rtdb_cell_records::{
    records::{Cell, Db, ForkSource, MAX_CURSOR_FIELD_BYTES, Pool, RoutePosition, ScopeRef, TerminalSealEvidenceRecord},
    seal_history::HistoryStart,
};
use rtdb_log::{feed_key::FeedInterval, terminal_register::TerminalSource, writer_seal::WriterSeal};
use rtdb_pool_feed::FeedPosition;
use rtdb_value::{coord::{DatabaseId, TerminalCut, Version}, error::Anomaly, id::TableRef};
use rtdb_wire::told::{cut::{Named, NamedForm, named_of}, field::{Refused, present}, reach::limit_of};
use tonic::Status;

use super::cell_step::{
    SelectorPlacesCheck, attach_route_name_valid, check_selector_places, confirm_scopes_nonempty,
    due_table_valid, fired_deadline_narrowed, lifecycle_mode_admitted, list_forks_has_after,
    pool_watch_follow_within, restore_chain_marker_valid, route_wait_clamped,
    scope_writer_epoch_valid, seal_history_genesis_within, seal_terminal_successor_nil_order,
    split_child_distinct, writer_continuation_restored_valid,
};
use super::order_step::{
    ReplayEnd, ReplayFault, replay_fault,
    ArmedAsk, ArmedFault, Audience, CursorFault, Fired, MAX_ROW_KEY_PREFIX, SealBytes, armed_fault, audience, cursor_fault, ends_a_parent, fired,
    is_inline_seal, reservation_pair, splits,
};
use crate::protocol::proto;
use crate::protocol::fields::{Bound, MAX_HEADS, admit_page_limit, require, require_at_most, require_pair, require_token, retry_key};

/// The typed selector a wire selector carries, refusing an absent kind and a place named twice.
pub(crate) fn selector(selector: Option<&proto::Selector>) -> std::result::Result<rtdb_value::place::Selector, &'static str> {
    use proto::selector::Kind;
    use rtdb_value::place::{MAX_SELECTOR_PLACES, Selector};

    match selector.and_then(|selector| selector.kind.as_ref()) {
        Some(Kind::Places(places)) => {
            let set: std::collections::BTreeSet<Vec<u8>> = places.places.iter().map(|place| place.to_vec()).collect();
            match check_selector_places(places.places.len(), set.len(), MAX_SELECTOR_PLACES) {
                SelectorPlacesCheck::TooMany => return Err("A selector names between one and 64 places"),
                SelectorPlacesCheck::Duplicate => return Err("A selector names each place once"),
                SelectorPlacesCheck::Valid => {}
            }
            let selector = Selector::Places(set);
            selector.check()?;
            Ok(selector)
        }
        Some(Kind::Family(family)) => {
            let selector = Selector::Family(family.to_vec());
            selector.check()?;
            Ok(selector)
        }
        None => Err("A selector requires its places or family"),
    }
}

fn decode_database_id(bytes: &[u8]) -> Result<DatabaseId, Status> {
    DatabaseId::from_slice(bytes).ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))
}

pub struct DecodedGrantRoots(pub Pool);

impl TryFrom<&proto::GrantRootsRequest> for DecodedGrantRoots {
    type Error = Status;

    fn try_from(request: &proto::GrantRootsRequest) -> Result<Self, Status> {
        require(crate::protocol::fields::feed_component(&request.pool), "grant_roots requires a pool name")?;
        Ok(Self(Pool::new(request.pool.clone())))
    }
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

/// A fork-filter opening is addressed by the child database's identity.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedForkFilterOpeningRequest {
    pub child_database_id: DatabaseId,
}

impl TryFrom<proto::ForkFilterOpeningRequest> for DecodedForkFilterOpeningRequest {
    type Error = Status;

    fn try_from(request: proto::ForkFilterOpeningRequest) -> Result<Self, Status> {
        Ok(Self {
            child_database_id: decode_database_id(&request.child_database_id)?,
        })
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
    pub reservation: Option<(Db, TerminalCut, proto::ForkReservationQuery)>,
}

impl TryFrom<proto::RouteRequest> for DecodedRoute {
    type Error = Status;

    fn try_from(request: proto::RouteRequest) -> Result<Self, Status> {
        let database = decode_database_id(&request.database_id)?;
        let Some(query) = request.fork_reservation else { return Ok(Self { database, reservation: None }) };
        let (child, source) = fork_reservation(Some(database), &query.child_database_id, query.parent_cut.as_ref(), &query.feed_key)?;
        Ok(Self { database, reservation: Some((child, source.cut, query)) })
    }
}

fn fork_reservation(
    routed: Option<DatabaseId>, child: &[u8], parent: Option<&proto::Cut>, feed_key: &[u8],
) -> Result<(Db, ForkSource), Status> {
    let child = crate::protocol::fields::reserved_uuid(child)?;
    let parent = parent.ok_or_else(|| invalid_request_status("a reservation requires the parent cut"))?;
    let parent_db = crate::protocol::fields::reserved_uuid(&parent.database_id)?;
    let database = routed.unwrap_or_else(|| DatabaseId::from_uuid(parent_db.0));
    require(reservation_pair(&database.0, &parent.database_id, child.0.as_bytes()), "a reservation requires its parent and a distinct child")?;
    let cut = parent.told().map_err(field_refused)?;
    require(ends_a_parent(cut.position, cut.time_micros.is_some()), "a reservation requires an exact timed parent cut")?;
    require_at_most(feed_key.len(), rtdb_log::feed_key::MAX_FEED_KEY, proto::refusal::LimitKind::FeedKeyBytes, "adapter feed key is too long")?;
    let cut = TerminalCut { position: cut.position, time_micros: cut.time_micros };
    Ok((child, ForkSource { parent: parent_db, cut }))
}

/// A question whether a reserved fork, which was born with `birth_key`, can still be attached.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedForkAttachable {
    pub database: DatabaseId,
    pub birth_key: Vec<u8>,
}

impl TryFrom<proto::ForkAttachableRequest> for DecodedForkAttachable {
    type Error = Status;

    fn try_from(request: proto::ForkAttachableRequest) -> Result<Self, Status> {
        let database = decode_database_id(&request.database_id)?;
        let bound = rtdb_log::feed_key::MAX_FEED_KEY;
        require_at_most(request.birth_key.len(), bound, proto::refusal::LimitKind::FeedKeyBytes, "the birth key is too long")?;
        Ok(Self { database, birth_key: rtdb_log::feed_key::at_birth(&request.birth_key, database.uuid()) })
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
    rtdb_cell_records::pool_name::data_pool(pool.ok_or_else(invalid)?).map_err(|_| invalid())
}

fn route_limit(limit: u32, message: &'static str) -> Result<usize, Status> {
    admit_page_limit(limit, 256, 1024, message)
}

pub struct DecodedSealsAfter {
    pub database: DatabaseId,
    pub through: TerminalCut,
    pub start: Result<HistoryStart, crate::protocol::seal_evidence::SealRefused>,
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
                crate::protocol::seal_evidence::decode(&after, None).and_then(|(genesis, seal)| {
                    let seal = seal.ok_or(SealRefused::Malformed)?;
                    Ok(HistoryStart::After(WriterSeal { genesis, seal: Some(seal) }))
                })
            }
            Start::Genesis(genesis) => {
                let invalid = || invalid_request_status("invalid seal history genesis anchor");
                let segment = SegmentId(u128::from_be_bytes(genesis.segment_id.as_ref().try_into().map_err(|_| invalid())?));
                let chain = genesis.chain_base.as_ref().try_into().map_err(|_| invalid())?;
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

pub struct DecodedPoolHeadReplay {
    pub pool: Pool,
    pub cell: Cell,
    pub interval: FeedInterval,
    pub resume: Option<FeedPosition>,
    pub after_position: FeedPosition,
    pub through_position: FeedPosition,
    pub after: proto::PoolWatchPosition,
    pub through: proto::PoolWatchPosition,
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
    pub owner_counters: bool,
}

fn seal_bytes(sent: &proto::SealEvidence) -> SealBytes {
    SealBytes { genesis: sent.genesis.len(), segment: sent.segment_id.len(), seal: sent.seal.len() }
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
            owner_counters: request.owner_counters,
        })
    }
}

impl TryFrom<proto::PoolHeadReplayRequest> for DecodedPoolHeadReplay {
    type Error = Status;

    fn try_from(request: proto::PoolHeadReplayRequest) -> Result<Self, Status> {
        use crate::protocol::fields::{pool_feed_scope, pool_watch_position};

        let selection = request.interval.ok_or_else(|| invalid_request_status("missing head replay interval"))?;
        pool_feed_scope(&request.pool, std::slice::from_ref(&selection))?;
        let through = request.through.ok_or_else(|| invalid_request_status("missing head replay horizon"))?;
        let after = request.after.ok_or_else(|| invalid_request_status("missing head replay start"))?;
        let (start, end) = (pool_watch_position(&request.pool, &after)?, pool_watch_position(&request.pool, &through)?);
        let side = |position: &proto::PoolWatchPosition, cursor: &Option<FeedPosition>| ReplayEnd {
            of_cell: position.cell == through.cell,
            of_interval: position.intervals.as_slice() == std::slice::from_ref(&selection),
            positioned: cursor.is_some(),
        };
        let fault = replay_fault(side(&after, &start), side(&through, &end));
        let (after_position, through_position) = match (fault, start, end) {
            (None, Some(start), Some(end)) => (start, end),
            (Some(ReplayFault::OtherSelection), ..) => return Err(invalid_request_status("replay requires positions for the exact pool head interval")),
            (Some(ReplayFault::NoStart), ..) | (None, None, _) => return Err(invalid_request_status("head replay after must be a feed position")),
            (Some(ReplayFault::NoHorizon), ..) | (None, _, None) => return Err(invalid_request_status("head replay through must be a sampled horizon")),
        };
        let resume = match request.continuation {
            Some(bytes) => Some(FeedPosition::decode(&bytes).map_err(|_| invalid_request_status("invalid head replay continuation"))?),
            None => None,
        };
        Ok(Self {
            pool: Pool::new(request.pool),
            cell: Cell::new(through.cell.clone()),
            interval: feed_interval(&selection),
            resume,
            after_position,
            through_position,
            after,
            through,
        })
    }
}

#[derive(Debug)]
pub struct DecodedArmedDeadlines {
    pub pool: Pool,
    pub table: TableRef,
    pub purpose: Option<String>,
    pub row_key_prefix: Bytes,
    pub window: (i64, i64),
    pub limit: usize,
    pub continuation: Option<Bytes>,
}

// The armed cursor carries the shard component and suffix of a register key. The fired cursor carries its last component.
static ARMED_DEADLINES_CURSOR_BYTES: LazyLock<usize> = LazyLock::new(|| {
    let name = "1".repeat(MAX_CURSOR_FIELD_BYTES);
    proto::ArmedDeadlinesCursor {
        selection_digest: Bytes::from_static(&[0; 32]), shard: name.clone(), after: name,
    }.encoded_len()
});

static FIRED_DEADLINES_CURSOR_BYTES: LazyLock<usize> = LazyLock::new(|| {
    proto::FiredDeadlinesCursor {
        selection_digest: Bytes::from_static(&[0; 32]), after: "x".repeat(MAX_CURSOR_FIELD_BYTES),
    }.encoded_len()
});

impl TryFrom<proto::ArmedDeadlinesRequest> for DecodedArmedDeadlines {
    type Error = Status;

    fn try_from(request: proto::ArmedDeadlinesRequest) -> Result<Self, Status> {
        require(!request.pool.is_empty(), "an armed deadline page names its pool")?;
        let table = due_table(request.table)?;
        let window = (
            present("armed_deadlines.not_before_micros", request.not_before_micros).map_err(field_refused)?,
            present("armed_deadlines.through_micros", request.through_micros).map_err(field_refused)?,
        );
        let ask = ArmedAsk {
            purpose: (!request.purpose.is_empty()).then(|| rtdb_history::row_deadline::valid_role(&request.purpose)),
            prefix: request.row_key_prefix.len(),
            from: window.0,
            through: window.1,
        };
        if let Some(fault) = armed_fault(ask) {
            return Err(invalid_request_status(match fault {
                ArmedFault::Prefix => "invalid armed deadline row key prefix",
                ArmedFault::Purpose => "invalid armed deadline purpose",
                ArmedFault::EndsBeforeStart => "an armed deadline window ends at or after its start",
            }));
        }
        let limit = admit_page_limit(request.limit, 64, 128, "invalid armed deadline page size")?;
        require_token(request.continuation.as_ref(), *ARMED_DEADLINES_CURSOR_BYTES, "invalid armed deadline continuation")?;
        Ok(Self {
            pool: Pool::new(request.pool),
            table,
            purpose: (!request.purpose.is_empty()).then_some(request.purpose),
            row_key_prefix: request.row_key_prefix,
            window,
            limit,
            continuation: request.continuation,
        })
    }
}

#[derive(Debug)]
pub enum FiredDeadlineTable {
    Exact(TableRef),
    Prefix(TableRef),
}

/// What a page of fired deadlines lists.
#[derive(Debug)]
pub enum DecodedFiredSelection {
    Rows { table: FiredDeadlineTable, purpose: String, row_key_prefix: Bytes },
    /// One due of each database that has one, of any table and purpose.
    OnePerDatabase,
}

#[derive(Debug)]
pub struct DecodedFiredDeadlines {
    pub pool: Pool,
    pub selection: DecodedFiredSelection,
    pub limit: usize,
    pub continuation: Option<Bytes>,
}

impl TryFrom<proto::FiredDeadlinesRequest> for DecodedFiredDeadlines {
    type Error = Status;

    fn try_from(request: proto::FiredDeadlinesRequest) -> Result<Self, Status> {
        use rtdb_history::row_deadline::{DEFAULT_FIRED_PAGE_SIZE, MAX_FIRED_PAGE_SIZE};
        require(!request.pool.is_empty(), "a fired deadline page names its pool")?;
        let selection = decode_fired_selection(
            request.table, request.table_prefix, request.one_per_database, request.purpose, request.row_key_prefix,
        )?;
        let limit = admit_page_limit(request.limit, DEFAULT_FIRED_PAGE_SIZE, MAX_FIRED_PAGE_SIZE,
            "invalid fired deadline page size")?;
        require_token(request.continuation.as_ref(), *FIRED_DEADLINES_CURSOR_BYTES, "invalid fired deadline continuation")?;
        Ok(Self { pool: Pool::new(request.pool), selection, limit, continuation: request.continuation })
    }
}

fn decode_fired_selection(
    table: Option<proto::Table>, table_prefix: Option<proto::Table>, one_per_database: bool,
    purpose: String, row_key_prefix: Bytes,
) -> Result<DecodedFiredSelection, Status> {
    let narrowed = fired_deadline_narrowed(!purpose.is_empty(), !row_key_prefix.is_empty());
    let table = match fired(table.is_some(), table_prefix.is_some(), one_per_database, narrowed) {
        Fired::Table => Some(FiredDeadlineTable::Exact(due_table(table)?)),
        Fired::Prefix => {
            let prefix = table_prefix.ok_or_else(|| invalid_request_status("invalid typed fired deadline table prefix"))?;
            require(rtdb_typed::model::typed_table(&prefix.schema, &prefix.name), "invalid typed fired deadline table prefix")?;
            Some(FiredDeadlineTable::Prefix(TableRef::new(prefix.schema, prefix.name)))
        }
        Fired::OnePerDatabase => None,
        Fired::Unformed => return Err(invalid_request_status(
            "a fired deadline page names one table, one table prefix or one due per database, which takes no purpose or row key prefix",
        )),
    };
    let Some(table) = table else { return Ok(DecodedFiredSelection::OnePerDatabase); };
    require(rtdb_history::row_deadline::valid_role(&purpose), "a fired deadline page names one valid purpose")?;
    require(row_key_prefix.len() <= MAX_ROW_KEY_PREFIX, "invalid fired deadline row key prefix")?;
    Ok(DecodedFiredSelection::Rows { table, purpose, row_key_prefix })
}

fn due_table(table: Option<proto::Table>) -> Result<TableRef, Status> {
    let valid = match &table {
        Some(t) => due_table_valid(true, !t.schema.is_empty(), !t.name.is_empty()),
        None => due_table_valid(false, false, false),
    };
    let Some(table) = table.filter(|_| valid) else {
        return Err(invalid_request_status("adapter table requires a schema and name"));
    };
    Ok(TableRef::new(table.schema, table.name))
}

fn tenant_disposition(
    disposition: Option<proto::TenantDisposition>,
) -> rtdb_value::error::Result<Option<rtdb_domain::tenant::TenantSelectors>> {
    use proto::tenant_disposition::Disposition;
    use rtdb_value::{
        error::{Anomaly, Kind, UnsupportedKind},
    };
    use rtdb_domain::tenant::{INVALID_TENANT_SELECTOR, TenantSelectors};

    let Some(disposition) = disposition else { return Ok(None) };
    let restricted = match disposition.disposition {
        Some(Disposition::Restricted(restricted)) => restricted,
        Some(Disposition::Open(_)) => return Err(Anomaly::from_code(
            Kind::Unsupported(UnsupportedKind::Unsupported).code(), "Open tenant publication requires separate authority",
        ).with_context("feature", "tenant-open-publication".into())),
        None => return Err(Anomaly::from_code(INVALID_TENANT_SELECTOR, "A tenant grant requires an exact identity selector")),
    };
    let identities = restricted.identities.into_iter().map(identity_selector)
        .collect::<rtdb_value::error::Result<BTreeSet<_>>>()?;
    TenantSelectors::try_from(identities).map(Some)
}

/// The explicit Erase and Export extensions of a restricted disposition, structurally checked: each names a distinct
/// capability key with at least one right. Control checks that each also names a member of the final audience.
fn explicit_ceilings(
    disposition: Option<&proto::TenantDisposition>,
) -> rtdb_value::error::Result<rtdb_domain::tenant::ExplicitCeilings> {
    use proto::tenant_disposition::Disposition;
    use rtdb_domain::tenant::{ExplicitCeiling, ExplicitCeilings, ExtendedRights};

    let Some(Disposition::Restricted(restricted)) = disposition.and_then(|disposition| disposition.disposition.as_ref()) else {
        return Ok(ExplicitCeilings::NONE);
    };
    let entries = restricted.explicit_ceilings.iter().map(|ceiling| Ok(ExplicitCeiling {
        identity: identity_selector(ceiling.identity.clone().unwrap_or_default())?,
        rights: ExtendedRights { erase: ceiling.erase, export: ceiling.export },
    })).collect::<rtdb_value::error::Result<Vec<_>>>()?;
    ExplicitCeilings::try_from(entries)
}

/// One exact identity selector, decoded as written. Whether it is a valid member of a realm is the caller's judgment.
pub(crate) fn identity_selector(
    selector: proto::IdentitySelector,
) -> rtdb_value::error::Result<rtdb_domain::tenant::TenantSelector> {
    use proto::identity_selector::Identity;
    use rtdb_value::error::Anomaly;
    use rtdb_domain::{
        names::CellName,
        tenant::{AccountIncarnation, INVALID_TENANT_SELECTOR, TenantSelector},
    };

    let invalid = || Anomaly::from_code(INVALID_TENANT_SELECTOR, "A tenant grant requires an exact identity selector");
    Ok(match selector.identity.ok_or_else(invalid)? {
        Identity::Local(local) => TenantSelector::Local {
            realm: CellName::try_from(local.realm)?,
            subject: local.subject,
            incarnation: AccountIncarnation::from_bytes(local.incarnation[..].try_into().map_err(|_| invalid())?),
        },
        Identity::Oidc(oidc) => TenantSelector::Oidc { issuer: oidc.issuer, subject: oidc.subject },
        Identity::CapabilityKey(key) => {
            let key_digest: &[u8] = key.key_digest.as_ref();
            TenantSelector::CapabilityKey {
                cell: CellName::try_from(key.cell)?,
                key_digest: key_digest.try_into().map_err(|_| invalid())?,
            }
        },
    })
}

const STATEMENT_REQUIRED: &str = "a birth statement is exactly 32 bytes, not all zero";

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedCreate {
    pub placement: PlacedCreate<Option<rtdb_domain::tenant::TenantSelectors>>,
    pub retry_key: Bytes,
}

#[derive(Debug)]
pub enum LifecycleDecodeError {
    Malformed(Status),
    Invalid { database: Db, error: Anomaly },
}

impl TryFrom<proto::CreateRequest> for DecodedCreate {
    type Error = LifecycleDecodeError;

    fn try_from(request: proto::CreateRequest) -> Result<Self, Self::Error> {
        use LifecycleDecodeError::{Invalid, Malformed};
        let database = crate::protocol::fields::reserved_uuid(&request.database_id).map_err(Malformed)?;
        let bound = rtdb_log::feed_key::MAX_FEED_KEY;
        require_at_most(request.feed_key.len(), bound, proto::refusal::LimitKind::FeedKeyBytes, "adapter feed key is too long").map_err(Malformed)?;
        let census = census_register(request.census_register.as_ref())
            .map_err(|error| Malformed(invalid_request_status(error.to_string())))?;
        let class = match proto::DatabaseClass::try_from(request.class) {
            Ok(proto::DatabaseClass::Data) => DatabaseClass::Data,
            Ok(proto::DatabaseClass::Ledger) => DatabaseClass::Ledger,
            Ok(proto::DatabaseClass::Unspecified) | Err(_) => return Err(Malformed(invalid_request_status("adapter create names a known database class"))),
        };
        require(!request.name.is_empty(), "adapter create requires a name").map_err(Malformed)?;
        let pool_class = PoolClass::parse(&request.pool_class)
            .map_err(|error| Malformed(invalid_request_status(error.to_string())))?;
        retry_key(&request.retry_key).map_err(Malformed)?;
        let statement = BirthStatement::from_slice(&request.statement)
            .ok_or_else(|| Malformed(invalid_request_status(STATEMENT_REQUIRED)))?;

        let invalid = |error| Invalid { database, error };
        let name = DatabaseName::parse(&request.name).map_err(invalid)?;
        let placement = PlacedCreate {
            custody: if request.standalone { rtdb_history::disposal::Custody::Standalone } else { rtdb_history::disposal::Custody::Managed },
            custody_edep: request.custody_edep,
            stale_work_bound_micros: request.stale_work_bound_micros,
            ordering: rtdb_typed::reservation::DatabaseOrdering::Shared,
            name,
            pool_class,
            history_window: request.window_micros.map(Duration::from_micros),
            database,
            class,
            statement,
            census,
            ceilings: explicit_ceilings(request.tenant_disposition.as_ref()).map_err(invalid)?,
            audience: tenant_disposition(request.tenant_disposition).map_err(invalid)?,
            feed_key: request.feed_key.to_vec(),
        };
        Ok(Self { placement, retry_key: request.retry_key })
    }
}

#[cfg(test)]
fn restricted_test_audience(subjects: &[&str]) -> proto::TenantDisposition {
    proto::TenantDisposition {
        disposition: Some(proto::tenant_disposition::Disposition::Restricted(proto::RestrictedTenant {
            identities: subjects.iter().map(|subject| proto::IdentitySelector {
                identity: Some(proto::identity_selector::Identity::Local(proto::identity_selector::Local {
                    realm: "cell".to_owned(), subject: (*subject).to_owned(), incarnation: Bytes::from_static(&[1; 16]),
                })),
            }).collect(), explicit_ceilings: Vec::new(),
        })),
    }
}

#[test]
fn census_wire_preserves_the_validated_register() -> rtdb_value::error::Result<()> {
    use rtdb_value::{census::{COUNTER_FIELD, CensusGroup, CensusCounter, CensusRegister}, id::TableRef, place::Selector};

    let table = TableRef::new("sys", "items");
    let groups = vec![
        CensusGroup { name: "items".into(), table: table.clone(), selector: Selector::Family(b"items".to_vec()) },
        CensusGroup {
            name: "home".into(), table: table.clone(),
            selector: Selector::Places([b"west".to_vec(), b"east".to_vec()].into_iter().collect()),
        },
    ];
    let counter = CensusCounter { name: "count".into(), table, key: vec![0, 255], field: COUNTER_FIELD.into() };
    let register = CensusRegister::with_counters(5, groups, vec![counter])?;
    let mut wire = rtdb_adapter_api::typed::census_register_to_wire(&register);
    let decoded = census_register(Some(&wire))?;
    assert_eq!(decoded, register);
    assert_eq!(decoded.digest(), register.digest());
    wire.version = 0;
    assert!(census_register(Some(&wire)).is_err());
    Ok(())
}

fn census_register(declaration: Option<&proto::CensusRegister>) -> rtdb_value::error::Result<rtdb_value::census::CensusRegister> {
    use rtdb_value::census::{CensusCounter, CensusGroup, CensusRegister};
    use rtdb_value::id::TableRef;

    match declaration {
        Some(declaration) => {
            let groups = declaration
                .groups
                .iter()
                .map(|group| {
                    let invalid = |message: &str| Anomaly::from_code(rtdb_value::errors::CENSUS_REGISTER, message.to_owned());
                    let table = group.table.as_ref().ok_or_else(|| invalid("A census group must name a table"))?;
                    let selector = selector(group.selector.as_ref()).map_err(invalid)?;
                    Ok(CensusGroup { name: group.name.clone(), table: TableRef::new(&table.schema, &table.name), selector })
                })
                .collect::<rtdb_value::error::Result<_>>()?;
            let counters = declaration
                .counters
                .iter()
                .map(|counter| {
                    let table = counter.table.as_ref().ok_or_else(|| {
                        Anomaly::from_code(rtdb_value::errors::CENSUS_REGISTER, "A census counter must name a table")
                    })?;
                    Ok(CensusCounter {
                        name: counter.name.clone(),
                        table: TableRef::new(&table.schema, &table.name),
                        key: counter.key.to_vec(),
                        field: counter.field.clone(),
                    })
                })
                .collect::<rtdb_value::error::Result<_>>()?;
            CensusRegister::with_counters(declaration.version, groups, counters)
        }
        None => Ok(CensusRegister::ungrouped()),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedAttach {
    pub child: Db,
    pub source: ForkSource,
    pub feed_key: Vec<u8>,
    pub fork_retry_key: ForkRetryKey,
    pub name: Option<DatabaseName>,
    pub audience: AttachAudience,
    /// The extensions this Attach declares in its inherited or fresh disposition.
    pub ceilings: rtdb_domain::tenant::ExplicitCeilings,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum AttachAudience {
    Inherited(Option<rtdb_domain::tenant::TenantSelectors>),
    Fresh { audience: rtdb_domain::tenant::TenantSelectors, consent: PublicationConsent },
}

/// The client's signed consent to one fresh-audience publication, which Control opens.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PublicationConsent {
    pub subject_public_key: Vec<u8>,
    pub signed_statement: Vec<u8>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedFork {
    pub custody_edep: Option<u64>,
    pub child: Db,
    pub parent: Db,
    pub cut: TerminalCut,
    pub filter: Option<rtdb_history::fork_scope::ForkScopeFilter>,
    pub mode: Option<proto::ForkMode>,
    pub feed_key: Vec<u8>,
    pub retry_key: ForkRetryKey,
    pub evidence: Vec<u8>,
    /// `None` repeats the parent's.
    pub statement: Option<BirthStatement>,
    /// `None` is for the parent's audience.
    pub audience: Option<AdmittedDigest>,
    pub purpose: ForkPurpose,
}

impl DecodedFork {
    /// Decodes a fork order and its Exact parent seal.
    pub fn decode(request: &proto::ForkRequest) -> Result<Self, Status> {
        use crate::protocol::fields::{exact_writer_seal, reserved_uuid};
        let ForkForm { child, parent, inherits, audience } = carried::fork(request);
        let child = reserved_uuid(child)?;
        let (retry_key, statement, audience) = decode_fork_metadata(request, audience)?;
        let cut = request.parent_cut.as_ref().ok_or_else(|| invalid_request_status("adapter fork requires a parent cut"))?
            .told().map_err(field_refused)?;
        let parent = Db(uuid::Uuid::from_bytes(decode_database_id(parent.ok_or_else(|| invalid_request_status("adapter database id must be 16 bytes"))?)?.0));
        require(parent != child, "adapter fork requires a distinct child")?;
        require(ends_a_parent(cut.position, cut.time_micros.is_some()), "adapter fork requires an exact timed parent cut")?;
        let filter = limit_of("fork.inherits", inherits).map_err(field_refused)?;
        let filter = filter.map(|filter| decode_fork_filter(&filter.entries)).transpose()?;
        let purpose = decode_fork_purpose(request.purpose)?;
        require_pair(filter.is_some(), Bound::Needs, purpose == ForkPurpose::Branch, "a fork that continues its parent takes no filter")?;
        let invalid = || invalid_request_status("adapter fork requires the parent's committed Exact seal with inline genesis");
        let seal = request.parent_seal.as_ref().ok_or_else(|| invalid_request_status("adapter fork requires exactly one parent cut proof"))?;
        let writer = exact_writer_seal(seal).map_err(|_| invalid())?;
        require(writer.genesis.db.db.0.to_be_bytes() == *parent.0.as_bytes(), "adapter fork requires the parent's committed Exact seal with inline genesis")?;
        let evidence = writer.bytes().ok_or_else(invalid)?;
        Ok(Self {
            child, parent, cut: TerminalCut { position: cut.position, time_micros: cut.time_micros }, filter,
            custody_edep: request.custody_edep, mode: fork_mode(request.mode), feed_key: request.feed_key.to_vec(),
            retry_key, evidence, statement, audience, purpose,
        })
    }
}

fn decode_fork_purpose(raw: i32) -> Result<ForkPurpose, Status> {
    match proto::ForkPurpose::try_from(raw) {
        Ok(proto::ForkPurpose::Continue) => Ok(ForkPurpose::Continue),
        Ok(proto::ForkPurpose::Branch) => Ok(ForkPurpose::Branch),
        Ok(proto::ForkPurpose::Unspecified) | Err(_) =>
                return Err(invalid_request_status("adapter fork requires a purpose: continue the database or branch from it")),
    }
}

fn decode_fork_metadata(
    request: &proto::ForkRequest, audience: Option<rtdb_wire::told::reach::Reach<&[u8]>>,
) -> Result<(ForkRetryKey, Option<BirthStatement>, Option<AdmittedDigest>), Status> {
    require_at_most(request.feed_key.len(), rtdb_log::feed_key::MAX_FEED_KEY, proto::refusal::LimitKind::FeedKeyBytes, "adapter feed key is too long")?;
    let retry_key = ForkRetryKey::from_wire(&request.retry_key).map_err(|error| invalid_request_status(error.to_string()))?;
    let statement = request.statement.as_ref().map(|sent| {
        BirthStatement::from_slice(sent).ok_or_else(|| invalid_request_status(STATEMENT_REQUIRED))
    }).transpose()?;
    let audience = limit_of("fork.bound_to", audience).map_err(field_refused)?.map(|sent| {
        <[u8; 32]>::try_from(sent).map(AdmittedDigest::new).map_err(|_| invalid_request_status("an audience digest is exactly 32 bytes"))
    }).transpose()?;
    Ok((retry_key, statement, audience))
}

fn decode_fork_filter(entries: &[proto::ForkFilterEntry]) -> Result<rtdb_history::fork_scope::ForkScopeFilter, Status> {
    require(entries.len() <= rtdb_history::fork_scope::MAX_FORK_FILTER_ENTRIES, "adapter fork filter admits at most 64 entries")?;
    fork_filter(entries).map_err(|error| invalid_request_status(error.message.unwrap_or_default()))
}

/// The fork filter wire entries carry, in canonical sorted order: each a table, a selector and an optional id range.
fn fork_filter(entries: &[proto::ForkFilterEntry]) -> rtdb_value::error::Result<rtdb_history::fork_scope::ForkScopeFilter> {
    use rtdb_value::id::TableRef;

    let invalid = |message: &str| Anomaly::from_code(rtdb_history::errors::FORK_RANGE, message.to_owned());
    let lost = |refused: Refused| invalid(&refused.to_string());
    let mut filter = rtdb_history::fork_scope::ForkScopeFilter::builder();
    for entry in entries {
        let table = entry.table.as_ref().ok_or_else(|| invalid("A fork filter entry must name a table"))?;
        let table = TableRef::new(&table.schema, &table.name);
        let selector = selector(entry.selector.as_ref()).map_err(invalid)?;
        filter = match limit_of("fork.entry.ids", carried::entry_ids(entry)).map_err(lost)? {
            Some(range) => {
                let IdsForm { start, end } = carried::id_range(range);
                let start = present("fork.entry.ids.start", start).map_err(lost)?;
                let end = limit_of("fork.entry.ids.end", end).map_err(lost)?;
                filter.select_ids(table, selector, start.to_vec(), end.map(<[u8]>::to_vec))?
            }
            None => filter.select(table, selector)?,
        };
    }
    filter.build()
}

impl TryFrom<proto::AttachRequest> for DecodedAttach {
    type Error = LifecycleDecodeError;

    fn try_from(request: proto::AttachRequest) -> Result<Self, Self::Error> {
        use LifecycleDecodeError::{Invalid, Malformed};
        let (child, source) = fork_reservation(None, &request.child_database_id, request.parent_cut.as_ref(), &request.feed_key).map_err(Malformed)?;
        let feed_key = rtdb_log::feed_key::at_birth(&request.feed_key, child.0);
        let fork_retry_key = ForkRetryKey::from_wire(&request.fork_retry_key)
            .map_err(|error| Malformed(invalid_request_status(error.to_string())))?;
        let has_nonempty_name = request.name.as_deref().map(|n| !n.is_empty());
        require(attach_route_name_valid(has_nonempty_name.is_some(), has_nonempty_name == Some(true)), "an explicit route name is not empty")
            .map_err(Malformed)?;
        let name = request.name.as_deref().map(DatabaseName::parse).transpose()
            .map_err(|error| Invalid { database: child, error })?;
        let (audience, ceilings) = decode_attach_audience(child, &request)?;
        Ok(Self { child, source, feed_key, fork_retry_key, name, audience, ceilings })
    }
}

fn decode_attach_audience(
    child: Db, request: &proto::AttachRequest,
) -> Result<(AttachAudience, rtdb_domain::tenant::ExplicitCeilings), LifecycleDecodeError> {
    use LifecycleDecodeError::{Invalid, Malformed};
    let named = audience(
        request.tenant_disposition.is_some(), request.fresh_tenant_disposition.is_some(), request.fresh_publication_consent.is_some(),
    );
    let invalid = |error| Invalid { database: child, error };
    let ceilings = explicit_ceilings(request.fresh_tenant_disposition.as_ref().or(request.tenant_disposition.as_ref()))
        .map_err(invalid)?;
    let audience = match named {
        Audience::Fresh => {
            let consent = request.fresh_publication_consent.as_ref()
                .ok_or_else(|| Malformed(invalid_request_status("a fresh tenant disposition and its publication consent are given together")))?;
            let audience = tenant_disposition(request.fresh_tenant_disposition.clone()).map_err(invalid)?
                .ok_or_else(|| Malformed(invalid_request_status("a fresh tenant disposition requires an audience")))?;
            AttachAudience::Fresh { audience, consent: PublicationConsent {
                subject_public_key: consent.subject_public_key.to_vec(), signed_statement: consent.signed_statement.to_vec(),
            } }
        }
        Audience::Inherited => AttachAudience::Inherited(tenant_disposition(request.tenant_disposition.clone()).map_err(invalid)?),
        Audience::TwoNamed => return Err(Malformed(invalid_request_status(
            "inherited and fresh tenant dispositions are mutually exclusive"))),
        Audience::Unpaired => return Err(Malformed(invalid_request_status(
            "a fresh tenant disposition and its publication consent are given together"))),
    };
    Ok((audience, ceilings))
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedDrop {
    pub scope: ScopeRef,
    pub retry_key: Bytes,
    pub caller_label: Bytes,
    pub holds: HoldStatement,
    pub owed_counters_abandoned: bool,
}

/// The hold decision of a Drop order. An order that has none, or an incomplete one, is refused: silence is not a decision.
/// Whether it names the database that the order drops is decided where the order is accepted (`DropHolds::ordered`).
pub fn hold_decision(wire: Option<rtdb_wire::admission::v1::HoldDecision>) -> Result<HoldStatement, Status> {
    use rtdb_wire::told::holds::{Ruling, Statement, statement_of};

    let wire = wire.ok_or_else(|| invalid_request_status("A Drop names what the owner of the legal holds decided"))?;
    let form = carried::statement(&wire);
    let Statement { dropped, listed, restore, ruling } = statement_of(form).map_err(field_refused)?;
    let id = |bytes| Db(uuid::Uuid::from_bytes(bytes));
    let decision = match ruling {
        Ruling::NoneStands { database, position, fence_version } => HoldDecision::NoneStands {
            database: id(database), position, fence_version: fence_version.map(Version),
        },
        Ruling::Released { statement, fence_version } => HoldDecision::Released { statement, fence_version: fence_version.map(Version) },
        Ruling::TargetOnly => HoldDecision::TargetOnly,
        Ruling::ParentEnd { database, position } => HoldDecision::ParentEnd { database: id(database), position },
    };
    Ok(HoldStatement { dropped: id(dropped), listed: id(listed), restore, decision })
}

fn fork_mode(told: i32) -> Option<proto::ForkMode> {
    let parsed = proto::ForkMode::try_from(told).ok();
    parsed.filter(|mode| lifecycle_mode_admitted(true, *mode == proto::ForkMode::Unspecified))
}

/// The mode that a lifecycle request states. One that was left out is no mode, and so is an unknown number.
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
        let bound = rtdb_cell_records::records::MAX_DROP_CALLER_LABEL_BYTES;
        require_at_most(request.caller_label.len(), bound, proto::refusal::LimitKind::CallerLabelBytes, "drop caller label exceeds 256 bytes")?;
        retry_key(&request.retry_key)?;
        let holds = hold_decision(request.holds)?;
        Ok(Self {
            scope, retry_key: request.retry_key, caller_label: request.caller_label, holds,
            owed_counters_abandoned: request.owed_counters_abandoned,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedRestore {
    pub custody_edep: Option<u64>,
    pub scope: ScopeRef,
    pub target: TerminalCut,
    pub keep_name: Option<DatabaseName>,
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
        let undecided = || Malformed(invalid_request_status("A Restore names what the owner of the legal holds decided"));
        let holds = request.holds.ok_or_else(undecided)?;
        let restored = Db(uuid::Uuid::from_bytes(decode_database_id(&holds.restored_database_id).map_err(Malformed)?.0));
        let basis = match holds.decision.ok_or_else(undecided)? {
            proto::restore_holds::Decision::NoneStands(_) => RestoreBasis::NoneStands {
                writer_epoch: scope.writer_epoch,
                retry_key: suspension_retry_key,
                fence,
            },
        };
        let mode = lifecycle_mode(request.mode);
        let keep_name = match request.keep_undone {
            None => None,
            Some(keep) => {
                require(!keep.keep_as.is_empty(), "adapter restore keeps the undone head under a name").map_err(Malformed)?;
                Some(DatabaseName::parse(&keep.keep_as).map_err(|error| Invalid { database: scope.database_id, error })?)
            }
        };
        Ok(Self {
            scope,
            target,
            custody_edep: request.custody_edep,
            keep_name,
            retry_key: request.retry_key,
            statement: RestoreStatement { restored, basis },
            mode,
        })
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DecodedSealTerminal {
    pub evidence: TerminalSealEvidenceRecord,
    pub mode: Option<proto::LifecycleMode>,
    pub retry_key: Bytes,
}

#[cfg(test)]
impl DecodedSealTerminal {
    pub fn evidence(&self) -> &TerminalSealEvidenceRecord {
        &self.evidence
    }
}

impl TryFrom<&proto::SealTerminalRequest> for DecodedSealTerminal {
    type Error = LifecycleDecodeError;

    fn try_from(request: &proto::SealTerminalRequest) -> Result<Self, Self::Error> {
        use LifecycleDecodeError::Malformed;
        let SealForm { database, successor: named_successor } = carried::terminal_seal(request);
        let database = Db(uuid::Uuid::from_bytes(decode_database_id(database).map_err(Malformed)?.0));
        retry_key(&request.retry_key).map_err(Malformed)?;
        let capture_digest = request.capture_digest.as_ref().try_into()
            .map_err(|_| Malformed(invalid_request_status("adapter seal_terminal requires a 32-byte capture digest")))?;
        let retain_for = request.retain_for
            .ok_or_else(|| Malformed(invalid_request_status("adapter seal_terminal requires a retention duration in seconds")))?;
        let cut = named_cut("expected_head", request.expected_head.as_ref(), database).map_err(Malformed)?;
        let mode = lifecycle_mode(request.mode);
        let (successor, split_children, split_source) = decode_seal_cause(database, cut, mode, &request.cause, named_successor)?;
        let evidence = TerminalSealEvidenceRecord {
            database, successor, cut_version: rtdb_value::coord::Version(cut.position),
            cut_time_micros: cut.time_micros, capture_digest, sealed_batch: None,
            split_children, split_source, retain_for, retain_until_micros: None,
        };
        Ok(Self { evidence, mode, retry_key: request.retry_key.clone() })
    }
}

fn decode_seal_cause(
    database: Db, cut: TerminalCut, mode: Option<proto::LifecycleMode>,
    cause: &Option<proto::seal_terminal_request::Cause>, named_successor: Option<&[u8]>,
) -> Result<(uuid::Uuid, Vec<(Db, [u8; 32])>, Option<TerminalSource>), LifecycleDecodeError> {
    use proto::seal_terminal_request::Cause;
    use LifecycleDecodeError::{Invalid, Malformed};
    match cause {
        Some(Cause::SuccessorDatabaseId(_)) => {
            let bytes = named_successor.ok_or_else(|| Malformed(invalid_request_status("adapter database id must be 16 bytes")))?;
            let successor = uuid::Uuid::from_bytes(decode_database_id(bytes).map_err(Malformed)?.0);
            require(database.0 != successor, "adapter seal_terminal names the database as its own successor").map_err(Malformed)?;
            if seal_terminal_successor_nil_order(successor.is_nil(), mode == Some(proto::LifecycleMode::Order)) {
                let error = Anomaly::from_code(crate::protocol::errors::DATABASE_ID, "A terminal successor requires a nonzero database id");
                return Err(Invalid { database, error });
            }
            Ok((successor, Vec::new(), None))
        }
        Some(Cause::Split(split)) => decode_split_cause(database, cut, split).map_err(Malformed),
        None => Err(Malformed(invalid_request_status("adapter seal_terminal requires a cause"))),
    }
}

fn decode_split_cause(
    database: Db, cut: TerminalCut, split: &proto::TerminalSplit,
) -> Result<(uuid::Uuid, Vec<(Db, [u8; 32])>, Option<TerminalSource>), Status> {
    use crate::protocol::fields::reserved_uuid;
    require(ends_a_parent(cut.position, cut.time_micros.is_some()), "adapter split requires a positive cut and its recorded time")?;
    let split_source = split.source.as_ref().map(|source| {
        let database = reserved_uuid(&source.database_id)?;
        let source = source.told().map_err(field_refused)?;
        require(ends_a_parent(source.position, source.time_micros.is_some()), "adapter split source requires a positive cut and its recorded time")?;
        Ok::<_, Status>(TerminalSource { database, cut: TerminalCut { position: source.position, time_micros: source.time_micros } })
    }).transpose()?;
    require(splits(split.children.len(), split_source.is_some()), "adapter split has an invalid number of children")?;
    require_at_most(split.children.len(), rtdb_log::physical::MAX_SPLIT_SUCCESSORS, proto::refusal::LimitKind::SplitChildren, "adapter split has an invalid number of children")?;
    let mut ids = BTreeSet::new();
    let mut children = Vec::with_capacity(split.children.len());
    for child in &split.children {
        let child_db = reserved_uuid(&child.database_id)?;
        require(split_child_distinct(child_db != database, ids.insert(child_db)), "adapter split requires distinct child databases")?;
        let digest = child.filter_digest.as_ref().try_into().map_err(|_| invalid_request_status("adapter split child requires a 32-byte filter digest"))?;
        children.push((child_db, digest));
    }
    Ok((uuid::Uuid::nil(), children, split_source))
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

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct DecodedListForks {
    pub scope: ScopeRef,
    /// The last database of the page before.
    pub after: Option<Db>,
}

impl TryFrom<&proto::ListForksRequest> for DecodedListForks {
    type Error = Status;

    fn try_from(request: &proto::ListForksRequest) -> std::result::Result<Self, Status> {
        let after = if !list_forks_has_after(request.after.len()) { None } else {
            Some(Db(uuid::Uuid::from_bytes(decode_database_id(&request.after)?.0)))
        };
        Ok(Self { scope: decode_scope(request.scope.as_ref())?, after })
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
    fn a_fork_route_binds_the_whole_parent_and_a_distinct_child() {
        let parent = Bytes::copy_from_slice(&7_u128.to_be_bytes());
        let child = Bytes::copy_from_slice(&8_u128.to_be_bytes());
        let ask = |owner: Bytes, child_database_id: Bytes| proto::RouteRequest {
            database_id: parent.clone(),
            fork_reservation: Some(proto::ForkReservationQuery {
                child_database_id,
                parent_cut: Some(proto::Cut { database_id: owner, position: Some(2), time_micros: Some(0) }),
                feed_key: Bytes::from_static(b"fork-feed"),
            }),
        };
        let request = ask(parent.clone(), child.clone());
        let decoded = DecodedRoute::try_from(request.clone()).unwrap();
        let (db, cut, query) = decoded.reservation.unwrap();
        assert_eq!(db.0.as_bytes().as_slice(), child.as_ref());
        assert_eq!(cut.position, 2);
        assert_eq!(cut.time_micros, Some(0));
        assert_eq!(Some(query), request.fork_reservation);
        assert!(DecodedRoute::try_from(ask(parent.slice(..15), child.clone())).is_err());
        assert!(DecodedRoute::try_from(ask(child.clone(), child)).is_err());
        assert!(DecodedRoute::try_from(ask(parent.clone(), parent.clone())).is_err());
    }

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

    #[test]
    fn grant_roots_decodes_the_pool_component() {
        let decode = |pool: &str| DecodedGrantRoots::try_from(&proto::GrantRootsRequest { pool: pool.into() });
        assert_eq!(decode("pool-blue_1").unwrap().0.as_str(), "pool-blue_1");
        for invalid in ["", ".", "..", "p/q"] {
            assert!(decode(invalid).is_err());
        }
    }
    use rtdb_adapter_api::data::v1::HeadQuery;

    #[test]
    fn tenant_disposition_requires_a_valid_restricted_audience() {
        use proto::{identity_selector::{CapabilityKey, Identity}, tenant_disposition::{Disposition, Open}};

        assert_eq!(tenant_disposition(None).unwrap(), None);
        assert!(tenant_disposition(Some(proto::TenantDisposition::default())).is_err());
        assert!(tenant_disposition(Some(restricted_test_audience(&[]))).is_err());
        for incarnation in [vec![], vec![1; 15], vec![1; 17]] {
            let mut nameless = restricted_test_audience(&["alice"]);
            let Some(Disposition::Restricted(tenant)) = &mut nameless.disposition else { unreachable!() };
            let Some(Identity::Local(local)) = &mut tenant.identities[0].identity else { unreachable!() };
            local.incarnation = incarnation.into();
            assert!(tenant_disposition(Some(nameless)).is_err(), "a local account is its name and its whole incarnation");
        }
        assert!(tenant_disposition(Some(proto::TenantDisposition {
            disposition: Some(Disposition::Open(Open {})),
        })).is_err());
        let declaration = |key_digest: Vec<u8>| proto::TenantDisposition {
            disposition: Some(Disposition::Restricted(proto::RestrictedTenant {
                identities: vec![proto::IdentitySelector {
                    identity: Some(Identity::CapabilityKey(CapabilityKey { cell: "cell".into(), key_digest: key_digest.into() })),
                }], explicit_ceilings: Vec::new(),
            })),
        };
        assert!(tenant_disposition(Some(declaration(vec![7; 31]))).is_err());
        let access = tenant_disposition(Some(declaration(vec![7; 32]))).unwrap().unwrap();
        let cell = rtdb_domain::names::CellName::try_from("cell".to_owned()).unwrap();
        assert!(access.admits(&cell, rtdb_domain::tenant::TenantMember::CapabilityKey { cell: &cell, key_digest: [7; 32] }));
        assert!(!access.admits(&cell, rtdb_domain::tenant::TenantMember::Local { subject: "cell", incarnation: rtdb_domain::tenant::AccountIncarnation::from_bytes([1; 16]) }));
    }

    #[test]
    fn create_decodes_placement_and_preserves_wire_and_verb_refusals() {
        let database_id = Bytes::from_static(&[1; 16]);
        let retry_key = Bytes::from_static(&[2; 16]);
        let mut request = proto::CreateRequest {
            database_id: database_id.clone(),
            retry_key: retry_key.clone(),
            name: "orders".into(),
            pool_class: "data".into(),
            class: proto::DatabaseClass::Ledger.into(),
            window_micros: Some(23),
            stale_work_bound_micros: Some(2_592_000_000_000),
            tenant_disposition: Some(restricted_test_audience(&["alice", "bob", "alice"])),
            feed_key: Bytes::from_static(b"orders-and-returns"),
            statement: Bytes::from_static(&[0x5a; 32]),
            ..Default::default()
        };
        let decoded = DecodedCreate::try_from(request.clone()).unwrap();
        let database = Db(uuid::Uuid::from_bytes([1; 16]));
        assert_eq!(decoded.placement.database, database);
        assert_eq!(decoded.retry_key, retry_key);
        assert_eq!(decoded.placement.name.as_str(), "orders");
        assert_eq!(decoded.placement.pool_class, PoolClass::parse("data").unwrap());
        assert_eq!(decoded.placement.class, DatabaseClass::Ledger);
        assert_eq!(decoded.placement.custody, rtdb_history::disposal::Custody::Managed);
        let standalone = DecodedCreate::try_from(proto::CreateRequest { standalone: true, ..request.clone() }).unwrap();
        assert_eq!(standalone.placement.custody, rtdb_history::disposal::Custody::Standalone);
        assert_eq!(decoded.placement.history_window, Some(Duration::from_micros(23)));
        assert_eq!(decoded.placement.stale_work_bound_micros, request.stale_work_bound_micros);
        assert_eq!(decoded.placement.audience, tenant_disposition(Some(restricted_test_audience(&["bob", "alice"]))).unwrap());
        assert_eq!(decoded.placement.feed_key, b"orders-and-returns");
        assert_eq!(decoded.placement.census, rtdb_value::census::CensusRegister::ungrouped());

        assert_eq!(decoded.placement.statement.bytes(), [0x5a; 32]);
        assert!(DecodedCreate::try_from(proto::CreateRequest { class: 0, ..request.clone() }).is_err(), "a create says its class");
        for statement in [Bytes::new(), Bytes::from_static(&[0; 32]), Bytes::from_static(&[0x5a; 33])] {
            assert!(matches!(DecodedCreate::try_from(proto::CreateRequest { statement, ..request.clone() }),
                Err(LifecycleDecodeError::Malformed(status)) if status.code() == tonic::Code::InvalidArgument));
        }

        request.name = "invalid/name".into();
        assert!(matches!(DecodedCreate::try_from(request.clone()),
            Err(LifecycleDecodeError::Invalid { database: id, .. }) if id == database));
        request.class = -1;
        assert!(matches!(DecodedCreate::try_from(request), Err(LifecycleDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn attach_decodes_the_reservation_and_distinguishes_unnamed_from_invalid() {
        let fork_retry_key = Bytes::from_static(&[0x11; 32]);
        let database = Db(uuid::Uuid::from_bytes([7; 16]));
        let mut request = proto::AttachRequest {
            child_database_id: Bytes::copy_from_slice(database.0.as_bytes()),
            parent_cut: Some(proto::Cut { database_id: Bytes::from_static(&[8; 16]), position: Some(7), time_micros: Some(42) }),
            feed_key: Bytes::new(),
            fork_retry_key: fork_retry_key.clone(),
            name: None,
            tenant_disposition: Some(restricted_test_audience(&["alice", "alice"])),
            fresh_tenant_disposition: None,
            fresh_publication_consent: None,
        };
        let unnamed = DecodedAttach::try_from(request.clone()).unwrap();
        assert_eq!(unnamed.child, database);
        assert_eq!(unnamed.feed_key, database.0.as_bytes().to_vec());
        assert_eq!(unnamed.source, ForkSource {
            parent: Db(uuid::Uuid::from_bytes([8; 16])), cut: TerminalCut { position: 7, time_micros: Some(42) },
        });
        let malformed = |request| matches!(DecodedAttach::try_from(request), Err(LifecycleDecodeError::Malformed(_)));
        assert!(malformed(proto::AttachRequest { parent_cut: None, ..request.clone() }));
        let cut = request.parent_cut.clone().unwrap();
        for invalid in [
            proto::Cut { position: Some(0), ..cut.clone() },
            proto::Cut { time_micros: None, ..cut.clone() },
            proto::Cut { database_id: request.child_database_id.clone(), ..cut },
        ] {
            assert!(malformed(proto::AttachRequest { parent_cut: Some(invalid), ..request.clone() }));
        }
        assert!(malformed(proto::AttachRequest { feed_key: vec![0; rtdb_log::feed_key::MAX_FEED_KEY + 1].into(), ..request.clone() }));
        assert_eq!(unnamed.fork_retry_key.wire_bytes().as_slice(), fork_retry_key.as_ref());
        assert!(unnamed.name.is_none());
        assert_eq!(unnamed.audience, AttachAudience::Inherited(tenant_disposition(Some(restricted_test_audience(&["alice"]))).unwrap()));

        request.name = Some("orders".into());
        let named = DecodedAttach::try_from(request.clone()).unwrap();
        assert_eq!(named.name.unwrap().as_str(), "orders");
        request.name = Some("wrong/name".into());
        assert!(matches!(DecodedAttach::try_from(request.clone()),
            Err(LifecycleDecodeError::Invalid { database: id, .. }) if id == database));
        request.name = Some(String::new());
        assert!(matches!(DecodedAttach::try_from(request), Err(LifecycleDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument));
    }

    #[test]
    fn attach_fresh_audience_is_explicit_exclusive_and_consented() {
        let fresh = restricted_test_audience(&["destination-service"]);
        let consent = proto::CopyPublicationConsent {
            subject_public_key: Bytes::from_static(&[1; 44]), signed_statement: Bytes::from_static(&[2; 64]),
        };
        let mut request = proto::AttachRequest {
            child_database_id: Bytes::from_static(&[7; 16]),
            parent_cut: Some(proto::Cut { database_id: Bytes::from_static(&[8; 16]), position: Some(7), time_micros: Some(42) }),
            feed_key: Bytes::from_static(b"fork-feed"),
            fork_retry_key: Bytes::from_static(&[0x11; 32]),
            name: None,
            tenant_disposition: None,
            fresh_tenant_disposition: Some(fresh.clone()),
            fresh_publication_consent: Some(consent.clone()),
        };
        let expected = tenant_disposition(Some(fresh.clone())).unwrap().unwrap();
        let decoded = DecodedAttach::try_from(request.clone()).unwrap();
        assert_eq!(decoded.feed_key, b"fork-feed");
        assert_eq!(decoded.audience, AttachAudience::Fresh {
            audience: expected, consent: PublicationConsent { subject_public_key: vec![1; 44], signed_statement: vec![2; 64] },
        });
        let malformed = |request| matches!(DecodedAttach::try_from(request), Err(LifecycleDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument);
        assert!(malformed(proto::AttachRequest { fresh_publication_consent: None, ..request.clone() }));
        assert!(malformed(proto::AttachRequest { fresh_tenant_disposition: None, ..request.clone() }));
        request.tenant_disposition = Some(fresh);
        assert!(malformed(request));
    }

    #[test]
    fn fork_decodes_a_sealed_parent_cut_and_refuses_another_position_or_unbounded_filter() {
        use crate::protocol::seal_evidence::{seal_evidence, tests::{genesis, seal}};
        use logkeeper_contract::{Predecessor, Signer, chain_base};

        let signer = Signer::from_seed(&[7; 32]);
        let genesis = genesis(&signer, 1, Predecessor::Empty);
        let chain = chain_base(genesis.id());
        let batch = seal(&signer, &genesis, 0, 3, chain, chain, 3);
        let mut request = proto::ForkRequest {
            purpose: proto::ForkPurpose::Branch.into(),
            custody_edep: None,
            child_database_id: Bytes::copy_from_slice(&12_u128.to_be_bytes()),
            parent_cut: Some(proto::Cut {
                database_id: Bytes::copy_from_slice(&7_u128.to_be_bytes()),
                position: Some(2),
                time_micros: Some(23),
            }),
            parent_seal: Some(seal_evidence(&genesis, Some(&batch), proto::SealKind::Exact)),
            retry_key: Bytes::from_static(&[5; 32]),
            feed_key: Bytes::from_static(b"fork-feed"),
            mode: proto::ForkMode::ReplayOnly.into(),
            statement: None, bound_to: Some(proto::fork_request::BoundTo::ParentsAudience(proto::Empty {})),
            inherits: Some(proto::fork_request::Inherits::Filter(proto::ForkFilter { entries: vec![proto::ForkFilterEntry {
                table: Some(proto::Table { schema: "app".into(), name: "rows".into() }),
                selector: Some(proto::Selector { kind: Some(proto::selector::Kind::Family(Bytes::from_static(b"p"))) }),
                ids: Some(proto::fork_filter_entry::Ids::EveryId(proto::Empty {})),
            }] })),
        };
        let decoded = DecodedFork::decode(&request).unwrap();
        assert_eq!(decoded.child, Db(uuid::Uuid::from_u128(12)));
        assert_eq!(decoded.parent, Db(uuid::Uuid::from_u128(7)));
        assert_eq!(decoded.cut, TerminalCut { position: 2, time_micros: Some(23) });
        assert_eq!(decoded.mode, Some(proto::ForkMode::ReplayOnly));
        let resolve = proto::ForkRequest { mode: proto::ForkMode::ResolveForkExpiry.into(), ..request.clone() };
        assert_eq!(DecodedFork::decode(&resolve).unwrap().mode, Some(proto::ForkMode::ResolveForkExpiry));
        assert_eq!(lifecycle_mode(resolve.mode), None, "resolution is unavailable to other lifecycle orders");
        let silent = proto::ForkRequest { mode: 0, ..request.clone() };
        assert_eq!(DecodedFork::decode(&silent).unwrap().mode, None, "a mode that was left out orders nothing");
        assert_eq!(decoded.retry_key.wire_bytes().as_slice(), request.retry_key.as_ref());
        assert_eq!(decoded.feed_key, b"fork-feed");
        assert_eq!((decoded.statement, decoded.audience), (None, None), "the parent's terms are repeated");
        let bound = |sent: Bytes| DecodedFork::decode(&proto::ForkRequest { bound_to: Some(proto::fork_request::BoundTo::Audience(sent)), ..request.clone() });
        assert_eq!(bound(Bytes::from_static(&[0x5c; 32])).unwrap().audience, Some(AdmittedDigest::new([0x5c; 32])));
        for sent in [Bytes::new(), Bytes::from_static(&[1; 31]), Bytes::from_static(&[1; 33])] {
            assert!(bound(sent).is_err_and(|error| error.code() == tonic::Code::InvalidArgument), "a malformed digest never reads as absent");
        }
        let stated = |sent: Bytes| DecodedFork::decode(&proto::ForkRequest { statement: Some(sent), ..request.clone() });
        assert_eq!(stated(Bytes::from_static(&[0x5b; 32])).unwrap().statement.unwrap().bytes(), [0x5b; 32]);
        for sent in [Bytes::new(), Bytes::from_static(&[0; 32]), Bytes::from_static(&[0x5b; 31])] {
            assert!(stated(sent).is_err_and(|error| error.code() == tonic::Code::InvalidArgument), "a malformed statement never reads as absent");
        }
        assert_eq!(decoded.purpose, ForkPurpose::Branch);
        let audienceless = proto::ForkRequest { bound_to: None, ..request.clone() };
        assert_eq!(DecodedFork::decode(&audienceless).unwrap_err().message(), "fork.bound_to is missing");
        let born = |purpose, inherits| DecodedFork::decode(&proto::ForkRequest { purpose, inherits, ..request.clone() });
        let every_row = || Some(proto::fork_request::Inherits::EveryRow(proto::Empty {}));
        let whole = proto::ForkPurpose::Continue.into();
        assert_eq!(born(whole, every_row()).unwrap().purpose, ForkPurpose::Continue);
        for (purpose, filter) in [(whole, request.inherits.clone()), (0, every_row()), (3, every_row())] {
            assert!(born(purpose, filter).is_err_and(|error| error.code() == tonic::Code::InvalidArgument), "no purpose is assumed");
        }
        assert_eq!(born(whole, None).unwrap_err().message(), "fork.inherits is missing", "a lost filter is not the whole database");
        assert_eq!(born(request.purpose, None).unwrap_err().message(), "fork.inherits is missing");
        let family = rtdb_history::fork_scope::ForkScopeFilter::family(rtdb_value::id::TableRef::new("app", "rows"), b"p").unwrap();
        let wire = rtdb_adapter_api::typed::fork_inheritance_to_wire(decoded.filter.as_ref()).unwrap();
        assert_eq!(request.inherits.as_ref(), Some(&wire));
        assert_eq!(every_row(), Some(rtdb_adapter_api::typed::fork_inheritance_to_wire(None).unwrap()));
        let intervals = rtdb_history::fork_scope::ForkScopeFilter::builder()
            .select_ids(rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Family(b"p".to_vec()),
                b"x".to_vec(), None).unwrap()
            .select_ids(rtdb_value::id::TableRef::new("app", "rows"), rtdb_value::place::Selector::Family(b"p".to_vec()),
                b"a".to_vec(), Some(b"b".to_vec())).unwrap().build().unwrap();
        let wire = rtdb_adapter_api::typed::fork_inheritance_to_wire(Some(&intervals)).unwrap();
        assert_eq!(born(request.purpose, Some(wire)).unwrap().filter, Some(intervals));
        assert_eq!(decoded.filter, Some(family));
        let seal = decoded.evidence;
        assert_eq!(rtdb_log::writer_seal::WriterSeal::decode(&seal).unwrap().seal, Some(batch));

        request.parent_cut.as_mut().unwrap().database_id = vec![3; 16].into();
        assert!(DecodedFork::decode(&request).is_err_and(|error| error.code() == tonic::Code::InvalidArgument));
        request.parent_cut.as_mut().unwrap().database_id = Bytes::copy_from_slice(&7_u128.to_be_bytes());
        let Some(proto::fork_request::Inherits::Filter(filter)) = request.inherits.as_mut() else { panic!("a filter") };
        filter.entries.resize(rtdb_history::fork_scope::MAX_FORK_FILTER_ENTRIES + 1, filter.entries[0].clone());
        let error = DecodedFork::decode(&request).unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
        assert_eq!(error.message(), "adapter fork filter admits at most 64 entries");
    }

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
    fn drop_carries_the_admitted_writer_epoch_caller_label_and_hold_decision() {
        use rtdb_wire::admission::v1::hold_decision::{ParentEnd, Decision, NoneStands};

        let label = Bytes::from_static(&[0, 255]);
        let mut request = proto::DropRequest {
            scope: Some(proto::ScopeRef { database_id: Bytes::from_static(&[3; 16]), writer_epoch: 7 }),
            retry_key: Bytes::from_static(&[9; 16]),
            caller_label: label.clone(),
            holds: None,
            owed_counters_abandoned: true,
        };
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "an order without a hold decision drops nothing");
        let none = Decision::NoneStands(NoneStands { database_id: vec![4; 16], position: Some(11), fence_version: Some(40) });
        let decision = |dropped, decision| Some(rtdb_wire::admission::v1::HoldDecision {
            dropped_database_id: dropped, listed_database_id: vec![2; 16], hidden_restore_id: None, decision: Some(decision),
        });
        request.holds = decision(Vec::new(), none.clone());
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "a decision that names no dropped database drops nothing");
        request.holds = decision(vec![3; 16], none.clone());
        request.holds.as_mut().unwrap().listed_database_id.clear();
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
            "a decision that names no database of the owner's records drops nothing");
        let unread = Decision::NoneStands(NoneStands { database_id: vec![4; 16], position: None, fence_version: Some(40) });
        request.holds = decision(vec![3; 16], unread);
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().message(), "holds.none_stands.position is missing",
            "a decision that does not say when the holds were read drops nothing");
        request.holds = decision(vec![3; 16], none);
        let decoded = DecodedDrop::try_from(request.clone()).unwrap();
        assert_eq!(decoded.holds, HoldStatement {
            dropped: Db(uuid::Uuid::from_bytes([3; 16])), listed: Db(uuid::Uuid::from_bytes([2; 16])), restore: None,
            decision: HoldDecision::NoneStands { database: Db(uuid::Uuid::from_bytes([4; 16])), position: 11, fence_version: Some(Version(40)) },
        });
        assert_eq!(decoded.scope, ScopeRef { database_id: Db(uuid::Uuid::from_bytes([3; 16])), writer_epoch: 7 });
        request.holds.as_mut().unwrap().hidden_restore_id = Some(vec![9; 32]);
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap().holds.restore, Some([9; 32]));
        for cut in [vec![], vec![9; 31]] {
            request.holds.as_mut().unwrap().hidden_restore_id = Some(cut);
            assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument,
                "a restore that is named by half is not one that nobody named");
        }
        assert!(decoded.owed_counters_abandoned);
        assert_eq!(decoded.retry_key, request.retry_key);
        assert_eq!(decoded.caller_label, label);
        let retired = |database_id| Decision::ParentEnd(ParentEnd { database_id, position: Some(11) });
        request.holds = decision(vec![3; 16], retired(vec![4; 16]));
        let id = |byte| Db(uuid::Uuid::from_bytes([byte; 16]));
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap().holds,
            HoldStatement { dropped: id(3), listed: id(2), restore: None, decision: HoldDecision::ParentEnd { database: id(4), position: 11 } });
        request.holds = decision(vec![3; 16], retired(vec![]));
        assert_eq!(DecodedDrop::try_from(request.clone()).unwrap_err().code(), tonic::Code::InvalidArgument);
        request.holds = decision(vec![3; 16], retired(vec![4; 16]));
        request.scope.as_mut().unwrap().writer_epoch = 0;
        assert_eq!(DecodedDrop::try_from(request).unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn restore_decodes_the_scoped_target_and_optional_kept_name() {
        let database_id = Bytes::from_static(&[5; 16]);
        let mut request = proto::RestoreRequest {
            custody_edep: None,
            scope: Some(proto::ScopeRef { database_id: database_id.clone(), writer_epoch: 7 }),
            to: Some(proto::NamedCut { database_id: database_id.clone(), position: Some(11), time_micros: Some(50) }),
            retry_key: Bytes::from_static(&[6; 24]),
            keep_undone: Some(proto::KeepUndone { keep_as: "orders-before-rewind".into() }),
            suspension_retry_key: Bytes::from_static(&[7; 24]),
            fence_cut: Some(proto::NamedCut { database_id: database_id.clone(), position: Some(20), time_micros: Some(90) }),
            holds: Some(proto::RestoreHolds {
                restored_database_id: database_id.clone(),
                decision: Some(proto::restore_holds::Decision::NoneStands(proto::restore_holds::NoneStands {})),
            }),
            mode: proto::LifecycleMode::ReplayOnly.into(),
        };
        let decoded = DecodedRestore::try_from(request.clone()).unwrap();
        let database = Db(uuid::Uuid::from_bytes([5; 16]));
        assert_eq!(decoded.scope, ScopeRef { database_id: database, writer_epoch: 7 });
        assert_eq!(decoded.target, TerminalCut { position: 11, time_micros: Some(50) });
        assert_eq!(decoded.keep_name.unwrap().as_str(), "orders-before-rewind");
        assert_eq!(decoded.retry_key, request.retry_key);
        assert_eq!(decoded.mode, Some(proto::LifecycleMode::ReplayOnly));
        assert_eq!(decoded.statement, RestoreStatement { restored: database, basis: RestoreBasis::NoneStands {
            writer_epoch: 7, retry_key: vec![7; 24], fence: TerminalCut { position: 20, time_micros: Some(90) },
        } });

        // The suspension and the decision about the holds are required, and the fence is one of this database.
        let incomplete: [fn(&mut proto::RestoreRequest); 7] = [
            |request| request.to.as_mut().unwrap().position = None,
            |request| request.fence_cut.as_mut().unwrap().position = None,
            |request| request.suspension_retry_key = Bytes::new(),
            |request| request.fence_cut = None,
            |request| request.fence_cut.as_mut().unwrap().database_id = Bytes::from_static(&[4; 16]),
            |request| request.holds = None,
            |request| request.holds.as_mut().unwrap().decision = None,
        ];
        for remove in incomplete {
            let mut request = request.clone();
            remove(&mut request);
            assert!(matches!(DecodedRestore::try_from(request), Err(LifecycleDecodeError::Malformed(status))
                if status.code() == tonic::Code::InvalidArgument));
        }

        request.keep_undone = Some(proto::KeepUndone { keep_as: "invalid/name".into() });
        assert!(matches!(DecodedRestore::try_from(request.clone()),
            Err(LifecycleDecodeError::Invalid { database: id, .. }) if id == database));
        request.to.as_mut().unwrap().database_id = Bytes::from_static(&[4; 16]);
        assert!(matches!(DecodedRestore::try_from(request), Err(LifecycleDecodeError::Malformed(status))
            if status.code() == tonic::Code::InvalidArgument));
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

    #[test]
    fn a_fork_filter_opening_decodes_the_child_identity_and_refuses_a_truncated_id() {
        let request = |width| proto::ForkFilterOpeningRequest { child_database_id: Bytes::from(vec![7; width]), writer_epoch: None };
        let decoded = DecodedForkFilterOpeningRequest::try_from(request(16)).unwrap();
        assert_eq!(decoded.child_database_id, DatabaseId([7; 16]));
        assert!(DecodedForkFilterOpeningRequest::try_from(request(15)).is_err_and(|error| error.code() == tonic::Code::InvalidArgument));
    }

}
