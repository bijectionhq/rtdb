//! The client-facing gRPC contract of `rtdb.data.v1`, `rtdb.cell.v1` and `rtdb.admin.v1`'s database administration
//! (Pass N §3.3, DEVIATIONS item 10).
//!
//! Pool services share an HTTP/2 connection per pool.
//! [`OperatorClient`] uses a separate mutual TLS connection to Control for `rtdb.operator.v1`.
//! [`DataClient`] and [`CellClient`] are the clients Bijection depends on: hand-written over
//! `tonic::client::Grpc` with the prost codec, one method per RPC, over any `GrpcService` (a `tonic` channel,
//! or an in-process service in tests).
//! The capability chain (`x-rtdb-capability-chain`) and `authorization` stay request metadata; the current
//! database name and the writer epoch are typed request fields.
//! An answer that ends without its gRPC status is an error here (`whole_stream`), never the end of a whole one.

use tonic::{
    IntoRequest, IntoStreamingRequest, Response, Status,
    client::{Grpc, GrpcService},
    codec::Streaming,
    codegen::{Body, Bytes, StdError, http::uri::PathAndQuery},
};
use crate::evidence::retired_wire::{Affordable, CheckedReplyCodec};

use rtdb_wire::admin::v1 as admin;

use crate::{cell::v1 as cell, data::v1 as data, operator::v1 as operator, whole_stream::WholeAnswers};

/// gRPC paths of `rtdb.data.v1.Data`.
pub mod data_paths {
    pub const SERVICE: &str = "rtdb.data.v1.Data";
    pub const READ: &str = rtdb_wire::requirement::DATA_READ_PATH;
    pub const PLAN_JOIN_ORDER: &str = "/rtdb.data.v1.Data/PlanJoinOrder";
    pub const READ_INDEX: &str = "/rtdb.data.v1.Data/ReadIndex";
    pub const FAMILY_RELAY_CAPABILITIES: &str = "/rtdb.data.v1.Data/FamilyRelayCapabilities";
    pub const FAMILY_SCAN: &str = "/rtdb.data.v1.Data/FamilyScan";
    pub const FAMILY_MEMBER_PAGE: &str = "/rtdb.data.v1.Data/FamilyMemberPage";
    pub const DESCENDANT_BINDING_PROBE: &str = "/rtdb.data.v1.Data/DescendantBindingProbe";
    pub const PLACE: &str = "/rtdb.data.v1.Data/Place";
    pub const READ_FENCES: &str = "/rtdb.data.v1.Data/ReadFences";
    pub const WATCH_INDEX_COVERAGE: &str = "/rtdb.data.v1.Data/WatchIndexCoverage";
    pub const SUBSCRIBE_GLOBAL_CHANGES: &str = "/rtdb.data.v1.Data/SubscribeGlobalChanges";
    pub const OWNER_COUNTER_PAGE: &str = "/rtdb.data.v1.Data/OwnerCounterPage";
    pub const OBSERVE_TRANSITIONS: &str = "/rtdb.data.v1.Data/ObserveTransitions";
    pub const READ_GLOBAL_GENERATIONS: &str = "/rtdb.data.v1.Data/ReadGlobalGenerations";
    pub const LIST_FENCE_ENROLLMENTS: &str = "/rtdb.data.v1.Data/ListFenceEnrollments";
    pub const SWAP_FENCE_LINEAGE: &str = "/rtdb.data.v1.Data/SwapFenceLineage";
    pub const READ_FENCE_ACTOR: &str = "/rtdb.data.v1.Data/ReadFenceActor";
    pub const SUBMIT: &str = "/rtdb.data.v1.Data/Submit";
    pub const CHANGES: &str = "/rtdb.data.v1.Data/Changes";
    pub const SEALED_CHANGES: &str = "/rtdb.data.v1.Data/SealedChanges";
    pub const SEALED_READ: &str = "/rtdb.data.v1.Data/SealedRead";
    pub const LOOKUP_REACTION_LAYOUT: &str = "/rtdb.data.v1.Data/LookupReactionLayout";
    pub const LOOKUP_REACTION_LANE: &str = "/rtdb.data.v1.Data/LookupReactionLane";
    pub const PENDING_ROW_DUES: &str = "/rtdb.data.v1.Data/PendingRowDues";
    pub const REACTION_DEBT: &str = "/rtdb.data.v1.Data/ReactionDebt";
    pub const PIN_FEED: &str = "/rtdb.data.v1.Data/PinFeed";
    pub const RELEASE_FEED_PIN: &str = "/rtdb.data.v1.Data/ReleaseFeedPin";
    pub const READ_PIN_REGISTER: &str = "/rtdb.data.v1.Data/ReadPinRegister";
    pub const HANDOFF: &str = "/rtdb.data.v1.Data/Handoff";
    pub const ERASE_STATUS: &str = "/rtdb.data.v1.Data/EraseStatus";
    pub const READ_RECOVERY_CERTIFICATE: &str = "/rtdb.data.v1.Data/ReadRecoveryCertificate";
    pub const RETAINED_FOOTPRINT: &str = "/rtdb.data.v1.Data/RetainedFootprint";
    pub const RETAINED_FLOOR: &str = "/rtdb.data.v1.Data/RetainedFloor";
    pub const RESTORABLE_FLOORS: &str = "/rtdb.data.v1.Data/RestorableFloors";
    pub const RAISE_FLOOR: &str = "/rtdb.data.v1.Data/RaiseFloor";
    pub const LOGICAL_CENSUS: &str = "/rtdb.data.v1.Data/LogicalCensus";
    pub const PLACE_CENSUS: &str = "/rtdb.data.v1.Data/PlaceCensus";
    pub const CAPABILITIES: &str = "/rtdb.data.v1.Data/Capabilities";
}

/// gRPC paths of `rtdb.cell.v1.Cell`.
pub mod cell_paths {
    pub const SERVICE: &str = "rtdb.cell.v1.Cell";
    pub const HEADS: &str = "/rtdb.cell.v1.Cell/Heads";
    pub const SEALS_AFTER: &str = "/rtdb.cell.v1.Cell/SealsAfter";
    pub const RESTORE_CHAIN: &str = "/rtdb.cell.v1.Cell/RestoreChain";
    pub const FORK_FILTER_OPENING: &str = "/rtdb.cell.v1.Cell/ForkFilterOpening";
    pub const GRANT_ROOTS: &str = "/rtdb.cell.v1.Cell/GrantRoots";
    pub const ROTATE_GRANT_ROOT: &str = "/rtdb.cell.v1.Cell/RotateGrantRoot";
    pub const FEED_POSITION: &str = "/rtdb.cell.v1.Cell/FeedPosition";
    pub const POOL_WATCH: &str = "/rtdb.cell.v1.Cell/PoolWatch";
    pub const POOL_HEAD_REPLAY: &str = "/rtdb.cell.v1.Cell/PoolHeadReplay";
    pub const ARMED_DEADLINES: &str = "/rtdb.cell.v1.Cell/ArmedDeadlines";
    pub const PENDING_OWNER_COUNTER_WAKES: &str = "/rtdb.cell.v1.Cell/PendingOwnerCounterWakes";
    pub const FIRED_DEADLINES: &str = "/rtdb.cell.v1.Cell/FiredDeadlines";
    pub const SERVING_SCOPE: &str = "/rtdb.cell.v1.Cell/ServingScope";
    pub const WRITER_CONTINUATION: &str = "/rtdb.cell.v1.Cell/WriterContinuation";
    pub const ROUTE: &str = "/rtdb.cell.v1.Cell/Route";
    pub const DATABASE_END: &str = "/rtdb.cell.v1.Cell/DatabaseEnd";
    pub const FORK_ATTACHABLE: &str = "/rtdb.cell.v1.Cell/ForkAttachable";
    pub const ROUTE_CHANGES: &str = "/rtdb.cell.v1.Cell/RouteChanges";
    pub const ROUTE_SNAPSHOT: &str = "/rtdb.cell.v1.Cell/RouteSnapshot";
    pub const POOL_ENVELOPE: &str = "/rtdb.cell.v1.Cell/PoolEnvelope";
    pub const CONFIRM_SCOPES: &str = "/rtdb.cell.v1.Cell/ConfirmScopes";
    pub const WATCH_SESSION: &str = "/rtdb.cell.v1.Cell/WatchSession";
    pub const CREATE: &str = "/rtdb.cell.v1.Cell/Create";
    pub const DROP: &str = "/rtdb.cell.v1.Cell/Drop";
    pub const FORK: &str = "/rtdb.cell.v1.Cell/Fork";
    pub const DISCARD_FORK: &str = "/rtdb.cell.v1.Cell/DiscardFork";
    pub const ATTACH: &str = "/rtdb.cell.v1.Cell/Attach";
    pub const RESTORE: &str = "/rtdb.cell.v1.Cell/Restore";
    pub const SEAL_TERMINAL: &str = "/rtdb.cell.v1.Cell/SealTerminal";
    pub const SUSPEND: &str = "/rtdb.cell.v1.Cell/Suspend";
    pub const READ_SUSPENSION: &str = "/rtdb.cell.v1.Cell/ReadSuspension";
    pub const LIST_FORKS: &str = "/rtdb.cell.v1.Cell/ListForks";
    pub const RESUME: &str = "/rtdb.cell.v1.Cell/Resume";
    pub const READ_LOSS_HOLDS: &str = "/rtdb.cell.v1.Cell/ReadLossHolds";
    pub const DECIDE_LOSS_HOLDS: &str = "/rtdb.cell.v1.Cell/DecideLossHolds";
}

/// gRPC paths of `rtdb.admin.v1.Admin`.
pub mod admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.Admin";
    pub const CREATE_DATABASE: &str = "/rtdb.admin.v1.Admin/CreateDatabase";
    pub const DELETE_DATABASE: &str = "/rtdb.admin.v1.Admin/DeleteDatabase";
    pub const FORK_DATABASE: &str = "/rtdb.admin.v1.Admin/ForkDatabase";
    pub const RESTORE_DATABASE: &str = "/rtdb.admin.v1.Admin/RestoreDatabase";
    pub const SUSPEND_DATABASE: &str = "/rtdb.admin.v1.Admin/SuspendDatabase";
    pub const RESUME_DATABASE: &str = "/rtdb.admin.v1.Admin/ResumeDatabase";
}

pub mod operator_paths {
    pub const SERVICE: &str = "rtdb.operator.v1.Operator";
    pub const READ_CELL_RECOVERY: &str = "/rtdb.operator.v1.Operator/ReadCellRecovery";
    pub const READ_SURVIVING_RECOVERY_CERTIFICATE: &str = "/rtdb.operator.v1.Operator/ReadSurvivingRecoveryCertificate";
    pub const FENCE_REGION_LOSS: &str = "/rtdb.operator.v1.Operator/FenceRegionLoss";
    pub const IMPORT_REGION_LOSS: &str = "/rtdb.operator.v1.Operator/ImportRegionLoss";
    pub const RECORD_DESTROYED_REGION: &str = "/rtdb.operator.v1.Operator/RecordDestroyedRegion";
    pub const RELEASE_REGION_IMPORT: &str = "/rtdb.operator.v1.Operator/ReleaseRegionImport";
    pub const SET_CELL_ACCOUNT: &str = "/rtdb.operator.v1.Operator/SetCellAccount";
    pub const GET_CELL_ACCOUNT: &str = "/rtdb.operator.v1.Operator/GetCellAccount";
    pub const LIST_CELL_ACCOUNTS: &str = "/rtdb.operator.v1.Operator/ListCellAccounts";
    pub const RESOLVE_FENCE_ACTOR: &str = "/rtdb.operator.v1.Operator/ResolveFenceActor";
    pub const REBUILD_FENCE_REGISTERS: &str = "/rtdb.operator.v1.Operator/RebuildFenceRegisters";
    pub const READ_FENCE_REBUILD: &str = "/rtdb.operator.v1.Operator/ReadFenceRebuild";
    pub const DISPOSE_FENCE_REBUILD_MEMBER: &str = "/rtdb.operator.v1.Operator/DisposeFenceRebuildMember";
    pub const RETIRE_POOL: &str = "/rtdb.operator.v1.Operator/RetirePool";
    pub const READ_GRANT_ROOTS: &str = "/rtdb.operator.v1.Operator/ReadGrantRoots";
    pub const REGISTER_GRANT_ROOT: &str = "/rtdb.operator.v1.Operator/RegisterGrantRoot";
    pub const REMOVE_GRANT_ROOT: &str = "/rtdb.operator.v1.Operator/RemoveGrantRoot";
    pub const WIDEN_GRANT_ROOT: &str = "/rtdb.operator.v1.Operator/WidenGrantRoot";
    pub const REVOKE_PRINCIPAL: &str = "/rtdb.operator.v1.Operator/RevokePrincipal";
    pub const SWAP_FENCE_LINEAGE: &str = "/rtdb.operator.v1.Operator/SwapFenceLineage";
    pub const ADMIN: &str = "/rtdb.operator.v1.Operator/Admin";
    pub const MOVE: &str = "/rtdb.operator.v1.Operator/Move";
    pub const DRAIN: &str = "/rtdb.operator.v1.Operator/Drain";
    pub const FINISH_BLOCK: &str = "/rtdb.operator.v1.Operator/FinishBlock";
    pub const SET_RESERVATION_LIMITS: &str = "/rtdb.operator.v1.Operator/SetReservationLimits";
    pub const READ_STORE_ADMISSION: &str = "/rtdb.operator.v1.Operator/ReadStoreAdmission";
    pub const SET_STORE_ADMISSION: &str = "/rtdb.operator.v1.Operator/SetStoreAdmission";
}

macro_rules! unary {
    ($(#[$doc:meta])* $name:ident, $path:expr, $request:ty, $reply:ty) => {
        $(#[$doc])*
        pub async fn $name(&mut self, request: impl IntoRequest<$request>) -> Result<Response<$reply>, Status> {
            self.ready().await?;
            let codec = self.reply_codec();
            self.inner.unary(request.into_request(), PathAndQuery::from_static($path), codec).await
        }
    };
}

macro_rules! client {
    ($(#[$doc:meta])* $client:ident, $codec:ident, $constructor:expr) => {
        $(#[$doc])*
        #[derive(Clone)]
        pub struct $client<T> {
            inner: Grpc<WholeAnswers<T>>,
        }

        impl<T: std::fmt::Debug> std::fmt::Debug for $client<T> {
            fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
                formatter.debug_struct(stringify!($client)).field("inner", &self.inner).finish_non_exhaustive()
            }
        }

        impl<T> $client<T>
        where
            T: GrpcService<tonic::body::Body>,
            T::Error: Into<StdError>,
            T::ResponseBody: Body<Data = Bytes> + Send + 'static,
            <T::ResponseBody as Body>::Error: Into<StdError> + Send,
        {
            pub fn new(inner: T) -> Self {
                Self { inner: Grpc::new(WholeAnswers::of(inner)) }
            }

            fn reply_codec<W, R>(&self) -> $codec<W, R> {
                ($constructor)()
            }

            /// Limits the size of a decoded reply message.
            pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
                self.inner = self.inner.max_decoding_message_size(limit);
                self
            }

            /// Limits the size of an encoded request message.
            pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
                self.inner = self.inner.max_encoding_message_size(limit);
                self
            }

            async fn ready(&mut self) -> Result<(), Status> {
                self.inner.ready().await.map_err(|error| Status::unavailable(format!("The connection is not ready: {}", error.into())))
            }
        }
    };
}

client!(
    /// The client of `rtdb.data.v1.Data`: byte-table reads, submits, the typed change feed, holds, handoff, erase
    /// status and census.
    DataClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> DataClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    /// One read: its pages at one admitted cut, through the terminal page, or one refusal.
    pub async fn read(&mut self, request: impl IntoRequest<data::ReadRequest>) -> Result<Response<Streaming<data::ReadReply>>, Status> {
        self.read_within(request, |_, _| true).await
    }

    /// The same read for a caller that bounds what one answer may take of its memory.
    pub async fn read_within(
        &mut self, request: impl IntoRequest<data::ReadRequest>, affordable: Affordable,
    ) -> Result<Response<Streaming<data::ReadReply>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(data_paths::READ), CheckedReplyCodec::within(affordable)).await
    }

    /// One submit session in request order. Each request may first emit advisory `Decided` progress.
    /// A subsequent speculative read in that generation observes the decision at its position or later.
    /// A terminal `Applied`, `Validated` or `Refusal` completes the request, and a session-ending refusal closes the stream.
    ///
    /// # After an answer that was lost
    ///
    /// Send the same request again under the same retry key until an answer settles it. An `Applied` or a refusal with a
    /// `recorded_cut` does. A refusal without one speaks for the retry only: the first send can still be on its way and be
    /// applied later. A caller that does not want to repeat the request for ever closes the key with another request:
    ///
    /// ```no_run
    /// use rtdb_adapter_api::data::v1::{HistoryWindow, SubmitRequest};
    ///
    /// /// The request that closes the key of `original`. Its window ended long ago, so it changes nothing.
    /// fn closing(original: &SubmitRequest) -> SubmitRequest {
    ///     SubmitRequest {
    ///         within: Some(HistoryWindow::between(None, Some(0))),
    ///         guards: Vec::new(),
    ///         alternative: None,
    ///         fence_claims: Vec::new(),
    ///         expect_global: Vec::new(),
    ///         expect_epochs: None,
    ///         basis_generation: None,
    ///         ..original.clone()
    ///     }
    /// }
    /// ```
    ///
    /// It keeps the retry key, the principal, the database and at least one mutation.
    ///
    /// - `OutsideWindow` with `SIDE_LATE` and a `recorded_cut`: the key is closed. The original was not applied and never
    ///   will be, because it now gets `KeyConflict`.
    /// - `KeyConflict`: the original was decided first. Send it once more, unchanged, and its recorded answer comes back.
    /// - Anything else settles nothing: send the closing request again.
    pub async fn submit(
        &mut self,
        requests: impl IntoStreamingRequest<Message = data::SubmitRequest>,
    ) -> Result<Response<Streaming<data::SubmitReply>>, Status> {
        self.ready().await?;
        self.inner.streaming(requests.into_streaming_request(), PathAndQuery::from_static(data_paths::SUBMIT), CheckedReplyCodec::new()).await
    }

    /// One typed change feed: its first command opens it, each later one registers, renews or unregisters one interest
    /// under that interest's own authority, and the server pushes pages, registration, renewal and end answers per
    /// interest, and a final refusal or restore marker.
    pub async fn changes(
        &mut self,
        commands: impl IntoStreamingRequest<Message = data::ChangesCommand>,
    ) -> Result<Response<Streaming<data::ChangesReply>>, Status> {
        self.ready().await?;
        self.inner.streaming(commands.into_streaming_request(), PathAndQuery::from_static(data_paths::CHANGES), CheckedReplyCodec::new()).await
    }

    /// Drives one family Read from the private cell ingress connection.
    pub async fn family_scan(
        &mut self,
        commands: impl IntoStreamingRequest<Message = data::FamilyScanCommand>,
    ) -> Result<Response<Streaming<data::FamilyScanStep>>, Status> {
        self.ready().await?;
        self.inner.streaming(commands.into_streaming_request(), PathAndQuery::from_static(data_paths::FAMILY_SCAN), CheckedReplyCodec::new()).await
    }

    pub async fn subscribe_global_changes(
        &mut self, request: impl IntoRequest<data::SubscribeGlobalChangesRequest>,
    ) -> Result<Response<Streaming<data::GlobalChangesPage>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(data_paths::SUBSCRIBE_GLOBAL_CHANGES),
            CheckedReplyCodec::new()).await
    }

    unary!(
        /// Bounded disclosure-safe multiway join-order planning at one admitted cut.
        plan_join_order, data_paths::PLAN_JOIN_ORDER, data::PlanJoinOrderRequest, data::PlanJoinOrderReply
    );
    unary!(read_index, data_paths::READ_INDEX, data::ReadIndexRequest, data::ReadIndexReply);
    unary!(family_relay_capabilities, data_paths::FAMILY_RELAY_CAPABILITIES, data::Empty, data::Capabilities);
    unary!(family_member_page, data_paths::FAMILY_MEMBER_PAGE, data::FamilyMemberPageRequest, data::FamilyMemberPageReply);
    unary!(descendant_binding_probe, data_paths::DESCENDANT_BINDING_PROBE, data::DescendantBindingProbeRequest, data::DescendantBindingProbeReply);
    unary!(place, data_paths::PLACE, data::PlaceRequest, data::PlaceReply);
    unary!(read_fences, data_paths::READ_FENCES, data::ReadFencesRequest, data::FencePage);
    unary!(watch_index_coverage, data_paths::WATCH_INDEX_COVERAGE, data::WatchIndexCoverageRequest, data::WatchIndexCoverageReply);
    unary!(lookup_wakeup_layout, data_paths::LOOKUP_REACTION_LAYOUT, data::LookupReactionLayoutRequest, data::LookupReactionLayoutReply);
    unary!(wakeup_debt, data_paths::REACTION_DEBT, data::ReactionDebtRequest, data::ReactionDebtReply);
    unary!(lookup_wakeup_lane, data_paths::LOOKUP_REACTION_LANE, data::LookupReactionLaneRequest, data::LookupReactionLaneReply);
    unary!(owner_counter_page, data_paths::OWNER_COUNTER_PAGE, data::OwnerCounterPageRequest, data::OwnerCounterPage);
    unary!(observe_transitions, data_paths::OBSERVE_TRANSITIONS, data::ObserveTransitionsRequest, data::ObserveTransitionsReply);
    unary!(read_global_generations, data_paths::READ_GLOBAL_GENERATIONS, data::ReadGlobalGenerationsRequest, data::ReadGlobalGenerationsReply);
    unary!(list_fence_enrollments, data_paths::LIST_FENCE_ENROLLMENTS, data::ListFenceEnrollmentsRequest, data::ListFenceEnrollmentsReply);
    unary!(swap_fence_lineage, data_paths::SWAP_FENCE_LINEAGE, data::SwapFenceLineageRequest, data::SwapFenceLineageReply);
    unary!(
        /// The caller's own stable fence actor digest in this Cell.
        read_fence_actor, data_paths::READ_FENCE_ACTOR, data::ReadFenceActorRequest, data::ReadFenceActorReply
    );
    unary!(sealed_changes, data_paths::SEALED_CHANGES, data::SealedChangesRequest, data::SealedChangesReply);
    unary!(
        /// Typed queries at an exact cut of a terminally sealed database, a split's sealed parent included, within its hold.
        sealed_read, data_paths::SEALED_READ, data::SealedReadRequest, data::SealedReadReply
    );
    unary!(
        /// The pending row dues of one database: replaces Flight's `pending_row_dues` exchange.
        pending_row_dues, data_paths::PENDING_ROW_DUES, data::PendingRowDuesRequest, data::PendingRowDuesReply
    );
    unary!(pin_feed, data_paths::PIN_FEED, data::PinFeedRequest, data::PinFeedReply);
    unary!(release_feed_pin, data_paths::RELEASE_FEED_PIN, data::ReleaseFeedPinRequest, data::ReleaseFeedPinReply);
    unary!(
        /// One database's pin register: each class's budget and live members (R45 `ReadPinRegister`).
        read_pin_register, data_paths::READ_PIN_REGISTER, data::ReadPinRegisterRequest, data::ReadPinRegisterReply
    );
    unary!(handoff, data_paths::HANDOFF, data::HandoffRequest, data::HandoffReply);
    unary!(erase_status, data_paths::ERASE_STATUS, data::EraseStatusRequest, data::EraseStatusReply);
    unary!(read_recovery_certificate, data_paths::READ_RECOVERY_CERTIFICATE, data::ReadRecoveryCertificateRequest, data::ReadRecoveryCertificateReply);
    unary!(retained_footprint, data_paths::RETAINED_FOOTPRINT, data::RetainedFootprintRequest, data::RetainedFootprintReply);
    unary!(retained_floor, data_paths::RETAINED_FLOOR, data::RetainedFloorRequest, data::RetainedFloorReply);
    unary!(restorable_floors, data_paths::RESTORABLE_FLOORS, data::RestorableFloorsRequest, data::RestorableFloorsReply);
    unary!(raise_floor, data_paths::RAISE_FLOOR, data::RaiseFloorRequest, data::RaiseFloorReply);
    unary!(logical_census, data_paths::LOGICAL_CENSUS, data::LogicalCensusRequest, data::LogicalCensusReply);
    unary!(place_census, data_paths::PLACE_CENSUS, data::PlaceCensusRequest, data::PlaceCensusReply);
    unary!(capabilities, data_paths::CAPABILITIES, data::Empty, data::Capabilities);
}

client!(
    /// The client of `rtdb.cell.v1.Cell`: lifecycle, grant roots, pool watch and feed, heads, seals-after,
    /// fork-filter opening and serving scope.
    CellClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> CellClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    /// One watch session: database subscriptions and the pool feed, multiplexed by subscription id.
    pub async fn watch_session(
        &mut self,
        requests: impl IntoStreamingRequest<Message = cell::WatchSessionRequest>,
    ) -> Result<Response<Streaming<cell::WatchSessionReply>>, Status> {
        self.ready().await?;
        self.inner.streaming(requests.into_streaming_request(), PathAndQuery::from_static(cell_paths::WATCH_SESSION), CheckedReplyCodec::new()).await
    }

    unary!(heads, cell_paths::HEADS, cell::HeadsRequest, cell::HeadsReply);
    unary!(seals_after, cell_paths::SEALS_AFTER, cell::SealsAfterRequest, cell::SealsAfterReply);
    unary!(restore_chain, cell_paths::RESTORE_CHAIN, cell::RestoreChainRequest, cell::RestoreChainReply);
    unary!(fork_filter_opening, cell_paths::FORK_FILTER_OPENING, cell::ForkFilterOpeningRequest, cell::ForkFilterOpeningReply);
    unary!(grant_roots, cell_paths::GRANT_ROOTS, cell::GrantRootsRequest, cell::GrantRootsReply);
    unary!(rotate_grant_root, cell_paths::ROTATE_GRANT_ROOT, cell::RotateGrantRootRequest, cell::RotateGrantRootReply);
    unary!(feed_position, cell_paths::FEED_POSITION, cell::FeedPositionRequest, cell::FeedPositionReply);
    unary!(
        /// One poll of the pool feed.
        pool_watch, cell_paths::POOL_WATCH, cell::PoolWatchRequest, cell::PoolWatchReply
    );
    unary!(pool_head_replay, cell_paths::POOL_HEAD_REPLAY, cell::PoolHeadReplayRequest, cell::PoolHeadReplayReply);
    unary!(
        /// One page of the pool's armed row deadlines by due time and row selection.
        armed_deadlines, cell_paths::ARMED_DEADLINES, cell::ArmedDeadlinesRequest, cell::ArmedDeadlinesReply
    );
    unary!(
        /// One page of the pool's fired, unclaimed row deadlines of one table and purpose under a row-key prefix.
        fired_deadlines, cell_paths::FIRED_DEADLINES, cell::FiredDeadlinesRequest, cell::FiredDeadlinesReply
    );
    unary!(pending_owner_counter_wakes, cell_paths::PENDING_OWNER_COUNTER_WAKES,
        cell::PendingOwnerCounterWakesRequest, cell::PendingOwnerCounterWakesPage);
    unary!(serving_scope, cell_paths::SERVING_SCOPE, cell::ServingScopeRequest, cell::ServingScopeReply);
    unary!(
        /// Whether the writer that serves a database continues the one that the caller knew.
        writer_continuation, cell_paths::WRITER_CONTINUATION, cell::WriterContinuationRequest, cell::WriterContinuationReply
    );
    unary!(
        /// Where a database lives: its pool and RTDB's route generation, answered by any node of the cell.
        database_route, cell_paths::ROUTE, cell::RouteRequest, cell::RouteReply
    );
    unary!(
        /// What the pool that answers states of how a database ended. Check it with
        /// [`crate::evidence::database_end::verify_end_stated_by_pool`]. It is no permission to delete.
        database_end, cell_paths::DATABASE_END, cell::DatabaseEndRequest, cell::DatabaseEndReply
    );
    unary!(
        /// Whether a reserved fork can still be attached. `ATTACHABLE` held when it was read and reserves nothing.
        fork_attachable, cell_paths::FORK_ATTACHABLE, cell::ForkAttachableRequest, cell::ForkAttachableReply
    );
    unary!(
        /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
        route_changes, cell_paths::ROUTE_CHANGES, cell::RouteChangesRequest, cell::RouteChangesReply
    );
    unary!(
        /// One page of routes in the selected pool, under Read on the cell.
        route_snapshot, cell_paths::ROUTE_SNAPSHOT, cell::RouteSnapshotRequest, cell::RouteSnapshotReply
    );
    unary!(
        /// The addressed pool's limits and headroom.
        pool_envelope, cell_paths::POOL_ENVELOPE, cell::PoolEnvelopeRequest, cell::PoolEnvelopeReply
    );
    unary!(confirm_scopes, cell_paths::CONFIRM_SCOPES, cell::ConfirmScopesRequest, cell::ConfirmScopesReply);
    unary!(create, cell_paths::CREATE, cell::CreateRequest, cell::CreateReply);
    unary!(drop_database, cell_paths::DROP, cell::DropRequest, cell::DropReply);
    unary!(fork, cell_paths::FORK, cell::ForkRequest, cell::ForkReply);
    unary!(discard_fork, cell_paths::DISCARD_FORK, cell::ForkRequest, cell::ForkDiscardReply);
    unary!(attach, cell_paths::ATTACH, cell::AttachRequest, cell::AttachReply);
    unary!(restore, cell_paths::RESTORE, cell::RestoreRequest, cell::RestoreReply);
    unary!(seal_terminal, cell_paths::SEAL_TERMINAL, cell::SealTerminalRequest, cell::SealTerminalReply);
    unary!(suspend, cell_paths::SUSPEND, cell::SuspendRequest, cell::SuspendReply);
    unary!(read_suspension, cell_paths::READ_SUSPENSION, cell::ReadSuspensionRequest, cell::ReadSuspensionReply);
    unary!(list_forks, cell_paths::LIST_FORKS, cell::ListForksRequest, cell::ListForksReply);
    unary!(resume, cell_paths::RESUME, cell::ResumeRequest, cell::ResumeReply);
    unary!(read_loss_holds, cell_paths::READ_LOSS_HOLDS, cell::ReadLossHoldsRequest, cell::LossHoldsReply);
    unary!(decide_loss_holds, cell_paths::DECIDE_LOSS_HOLDS, cell::DecideLossHoldsRequest, cell::LossHoldsReply);
}

client!(
    /// The client of `rtdb.admin.v1.Admin`'s database administration, on a pool's listener.
    AdminClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> AdminClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(create_database, admin_paths::CREATE_DATABASE, admin::CreateDatabaseRequest, admin::NamedDatabase);
    unary!(delete_database, admin_paths::DELETE_DATABASE, admin::DeleteDatabaseRequest, admin::ErasureProof);
    unary!(fork_database, admin_paths::FORK_DATABASE, admin::ForkDatabaseRequest, admin::NamedDatabase);
    unary!(restore_database, admin_paths::RESTORE_DATABASE, admin::RestoreDatabaseRequest, admin::RestoredDatabase);
    unary!(suspend_database, admin_paths::SUSPEND_DATABASE, admin::SuspendDatabaseRequest, admin::Suspension);
    unary!(resume_database, admin_paths::RESUME_DATABASE, admin::ResumeDatabaseRequest, admin::ResumedDatabase);
}

client!(
    /// The operator plane client, authenticated by Control.
    OperatorClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> OperatorClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(read_cell_recovery, operator_paths::READ_CELL_RECOVERY, operator::ReadCellRecoveryRequest, operator::ReadCellRecoveryReply);
    unary!(read_surviving_recovery_certificate, operator_paths::READ_SURVIVING_RECOVERY_CERTIFICATE, operator::ReadSurvivingRecoveryCertificateRequest, operator::ReadSurvivingRecoveryCertificateReply);
    unary!(fence_region_loss, operator_paths::FENCE_REGION_LOSS, operator::FenceRegionLossRequest, cell::RegionLossReaderGrant);
    unary!(import_region_loss, operator_paths::IMPORT_REGION_LOSS, operator::RegionRecoveryImportRequest, cell::DeclaredLossBirth);
    unary!(record_destroyed_region, operator_paths::RECORD_DESTROYED_REGION, operator::RecordDestroyedRegionRequest, operator::DestroyedRegion);
    unary!(release_region_import, operator_paths::RELEASE_REGION_IMPORT, operator::ReleaseRegionImportRequest, operator::RegionImportReleased);
    unary!(set_cell_account, operator_paths::SET_CELL_ACCOUNT, operator::SetCellAccountRequest, operator::SetCellAccountReply);
    unary!(get_cell_account, operator_paths::GET_CELL_ACCOUNT, operator::GetCellAccountRequest, operator::GetCellAccountReply);
    unary!(list_cell_accounts, operator_paths::LIST_CELL_ACCOUNTS, operator::ListCellAccountsRequest, operator::ListCellAccountsReply);
    unary!(resolve_fence_actor, operator_paths::RESOLVE_FENCE_ACTOR, operator::ResolveFenceActorRequest, operator::ResolveFenceActorReply);
    unary!(rebuild_fence_registers, operator_paths::REBUILD_FENCE_REGISTERS, operator::RebuildFenceRegistersRequest, operator::FenceRebuildReply);
    unary!(read_fence_rebuild, operator_paths::READ_FENCE_REBUILD, operator::ReadFenceRebuildRequest, operator::FenceRebuildReply);
    unary!(dispose_fence_rebuild_member, operator_paths::DISPOSE_FENCE_REBUILD_MEMBER, operator::DisposeFenceRebuildMemberRequest, operator::FenceRebuildDisposal);
    unary!(retire_pool, operator_paths::RETIRE_POOL, operator::RetirePoolRequest, operator::RetirePoolReply);
    unary!(read_grant_roots, operator_paths::READ_GRANT_ROOTS, operator::ReadGrantRootsRequest, operator::GrantRootSet);
    unary!(register_grant_root, operator_paths::REGISTER_GRANT_ROOT, operator::RegisterGrantRootRequest, operator::GrantRootsEdited);
    unary!(remove_grant_root, operator_paths::REMOVE_GRANT_ROOT, operator::RemoveGrantRootRequest, operator::GrantRootsEdited);
    unary!(widen_grant_root, operator_paths::WIDEN_GRANT_ROOT, operator::WidenGrantRootRequest, operator::GrantRootsEdited);
    unary!(revoke_principal, operator_paths::REVOKE_PRINCIPAL, operator::RevokePrincipalRequest, operator::PrincipalRevoked);
    unary!(swap_fence_lineage, operator_paths::SWAP_FENCE_LINEAGE, operator::SwapFenceLineageRequest, data::SwapFenceLineageReply);
    unary!(admin, operator_paths::ADMIN, operator::AdminRequest, operator::AdminReply);

    /// Read or raise a named founder's bound through the authenticated Control service.
    pub async fn founder_bound(&mut self, order: crate::founder::FounderRequest) -> Result<crate::founder::FounderBound, Status> {
        let reply = self.admin(order.encode()?).await?.into_inner();
        order.decode(reply)
    }

    unary!(move_database, operator_paths::MOVE, operator::MoveRequest, operator::Completed);
    unary!(drain, operator_paths::DRAIN, operator::DrainRequest, operator::Completed);
    unary!(finish_block, operator_paths::FINISH_BLOCK, operator::FinishBlockRequest, operator::FinishBlockReply);
    unary!(set_reservation_limits, operator_paths::SET_RESERVATION_LIMITS, operator::SetReservationLimitsRequest, operator::SetReservationLimitsReply);
    unary!(read_store_admission, operator_paths::READ_STORE_ADMISSION, operator::ReadStoreAdmissionRequest, operator::StoreAdmission);
    unary!(set_store_admission, operator_paths::SET_STORE_ADMISSION, operator::SetStoreAdmissionRequest, operator::SetStoreAdmissionReply);

}

#[cfg(test)]
mod tests {
    use std::{
        convert::Infallible,
        sync::{Arc, Mutex},
    };

    use tonic::body::Body as GrpcBody;

    use super::*;

    /// An in-process service that records each request path and refuses it `Unimplemented`.
    fn recording() -> (Arc<Mutex<Vec<String>>>, impl GrpcService<GrpcBody, Error = Infallible, ResponseBody = GrpcBody> + Clone) {
        let paths = Arc::new(Mutex::new(Vec::new()));
        let seen = Arc::clone(&paths);
        let service = tower::service_fn(move |request: http::Request<GrpcBody>| {
            seen.lock().unwrap().push(request.uri().path().to_owned());
            std::future::ready(Ok::<_, Infallible>(Status::unimplemented("recorded").into_http::<GrpcBody>()))
        });
        (paths, service)
    }

    #[tokio::test]
    async fn every_data_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = DataClient::new(service);
        assert_eq!(
            client.changes(futures::stream::iter([data::ChangesCommand::default()])).await.unwrap_err().code(),
            tonic::Code::Unimplemented,
        );
        client.read(data::ReadRequest::default()).await.unwrap_err();
        client.submit(futures::stream::iter([data::SubmitRequest::default()])).await.unwrap_err();
        client.sealed_changes(data::SealedChangesRequest::default()).await.unwrap_err();
        client.sealed_read(data::SealedReadRequest::default()).await.unwrap_err();
        client.pending_row_dues(data::PendingRowDuesRequest::default()).await.unwrap_err();
        client.wakeup_debt(data::ReactionDebtRequest::default()).await.unwrap_err();
        client.pin_feed(data::PinFeedRequest::default()).await.unwrap_err();
        client.release_feed_pin(data::ReleaseFeedPinRequest::default()).await.unwrap_err();
        client.read_pin_register(data::ReadPinRegisterRequest::default()).await.unwrap_err();
        client.handoff(data::HandoffRequest::default()).await.unwrap_err();
        client.erase_status(data::EraseStatusRequest::default()).await.unwrap_err();
        client.read_recovery_certificate(data::ReadRecoveryCertificateRequest::default()).await.unwrap_err();
        client.read_index(data::ReadIndexRequest::default()).await.unwrap_err();
        client.place(data::PlaceRequest::default()).await.unwrap_err();
        client.retained_footprint(data::RetainedFootprintRequest::default()).await.unwrap_err();
        client.restorable_floors(data::RestorableFloorsRequest::default()).await.unwrap_err();
        client.retained_floor(data::RetainedFloorRequest::default()).await.unwrap_err();
        client.raise_floor(data::RaiseFloorRequest::default()).await.unwrap_err();
        client.logical_census(data::LogicalCensusRequest::default()).await.unwrap_err();
        client.capabilities(data::Empty::default()).await.unwrap_err();
        client.read_fence_actor(data::ReadFenceActorRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            data_paths::CHANGES, data_paths::READ, data_paths::SUBMIT,
            data_paths::SEALED_CHANGES, data_paths::SEALED_READ,
            data_paths::PENDING_ROW_DUES, data_paths::REACTION_DEBT, data_paths::PIN_FEED, data_paths::RELEASE_FEED_PIN, data_paths::READ_PIN_REGISTER,
            data_paths::HANDOFF, data_paths::ERASE_STATUS, data_paths::READ_RECOVERY_CERTIFICATE,
            data_paths::READ_INDEX, data_paths::PLACE, data_paths::RETAINED_FOOTPRINT, data_paths::RESTORABLE_FLOORS, data_paths::RETAINED_FLOOR,
            data_paths::RAISE_FLOOR,
            data_paths::LOGICAL_CENSUS, data_paths::CAPABILITIES, data_paths::READ_FENCE_ACTOR,
        ]);
    }

    #[tokio::test]
    async fn every_cell_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = CellClient::new(service);
        client.watch_session(futures::stream::iter([cell::WatchSessionRequest::default()])).await.unwrap_err();
        client.heads(cell::HeadsRequest::default()).await.unwrap_err();
        client.seals_after(cell::SealsAfterRequest::default()).await.unwrap_err();
        client.restore_chain(cell::RestoreChainRequest::default()).await.unwrap_err();
        client.fork_filter_opening(cell::ForkFilterOpeningRequest::default()).await.unwrap_err();
        client.grant_roots(cell::GrantRootsRequest::default()).await.unwrap_err();
        client.rotate_grant_root(cell::RotateGrantRootRequest::default()).await.unwrap_err();
        client.feed_position(cell::FeedPositionRequest::default()).await.unwrap_err();
        client.pool_watch(cell::PoolWatchRequest::default()).await.unwrap_err();
        client.pool_head_replay(cell::PoolHeadReplayRequest::default()).await.unwrap_err();
        client.armed_deadlines(cell::ArmedDeadlinesRequest::default()).await.unwrap_err();
        client.fired_deadlines(cell::FiredDeadlinesRequest::default()).await.unwrap_err();
        client.serving_scope(cell::ServingScopeRequest::default()).await.unwrap_err();
        client.writer_continuation(cell::WriterContinuationRequest::default()).await.unwrap_err();
        client.database_route(cell::RouteRequest::default()).await.unwrap_err();
        client.database_end(cell::DatabaseEndRequest::default()).await.unwrap_err();
        client.fork_attachable(cell::ForkAttachableRequest::default()).await.unwrap_err();
        client.route_changes(cell::RouteChangesRequest::default()).await.unwrap_err();
        client.route_snapshot(cell::RouteSnapshotRequest::default()).await.unwrap_err();
        client.pool_envelope(cell::PoolEnvelopeRequest::default()).await.unwrap_err();
        client.confirm_scopes(cell::ConfirmScopesRequest::default()).await.unwrap_err();
        client.create(cell::CreateRequest::default()).await.unwrap_err();
        client.drop_database(cell::DropRequest::default()).await.unwrap_err();
        client.fork(cell::ForkRequest::default()).await.unwrap_err();
        client.discard_fork(cell::ForkRequest::default()).await.unwrap_err();
        client.attach(cell::AttachRequest::default()).await.unwrap_err();
        client.restore(cell::RestoreRequest::default()).await.unwrap_err();
        client.seal_terminal(cell::SealTerminalRequest::default()).await.unwrap_err();
        client.suspend(cell::SuspendRequest::default()).await.unwrap_err();
        client.read_suspension(cell::ReadSuspensionRequest::default()).await.unwrap_err();
        client.list_forks(cell::ListForksRequest::default()).await.unwrap_err();
        client.resume(cell::ResumeRequest::default()).await.unwrap_err();
        client.read_loss_holds(cell::ReadLossHoldsRequest::default()).await.unwrap_err();
        client.decide_loss_holds(cell::DecideLossHoldsRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            cell_paths::WATCH_SESSION, cell_paths::HEADS, cell_paths::SEALS_AFTER, cell_paths::RESTORE_CHAIN,
            cell_paths::FORK_FILTER_OPENING, cell_paths::GRANT_ROOTS,
            cell_paths::ROTATE_GRANT_ROOT, cell_paths::FEED_POSITION, cell_paths::POOL_WATCH,
            cell_paths::POOL_HEAD_REPLAY, cell_paths::ARMED_DEADLINES, cell_paths::FIRED_DEADLINES, cell_paths::SERVING_SCOPE, cell_paths::WRITER_CONTINUATION, cell_paths::ROUTE, cell_paths::DATABASE_END, cell_paths::FORK_ATTACHABLE, cell_paths::ROUTE_CHANGES, cell_paths::ROUTE_SNAPSHOT, cell_paths::POOL_ENVELOPE,  cell_paths::CONFIRM_SCOPES,
            cell_paths::CREATE,
            cell_paths::DROP, cell_paths::FORK, cell_paths::DISCARD_FORK, cell_paths::ATTACH, cell_paths::RESTORE,
            cell_paths::SEAL_TERMINAL, cell_paths::SUSPEND, cell_paths::READ_SUSPENSION, cell_paths::LIST_FORKS, cell_paths::RESUME,
            cell_paths::READ_LOSS_HOLDS, cell_paths::DECIDE_LOSS_HOLDS,
        ]);
    }

    #[tokio::test]
    async fn every_deployment_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = AdminClient::new(service);
        client.create_database(admin::CreateDatabaseRequest::default()).await.unwrap_err();
        client.delete_database(admin::DeleteDatabaseRequest::default()).await.unwrap_err();
        client.fork_database(admin::ForkDatabaseRequest::default()).await.unwrap_err();
        client.restore_database(admin::RestoreDatabaseRequest::default()).await.unwrap_err();
        client.suspend_database(admin::SuspendDatabaseRequest::default()).await.unwrap_err();
        client.resume_database(admin::ResumeDatabaseRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            admin_paths::CREATE_DATABASE, admin_paths::DELETE_DATABASE, admin_paths::FORK_DATABASE,
            admin_paths::RESTORE_DATABASE, admin_paths::SUSPEND_DATABASE, admin_paths::RESUME_DATABASE,
        ]);
    }

    #[tokio::test]
    async fn every_operator_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = OperatorClient::new(service);
        client.read_cell_recovery(operator::ReadCellRecoveryRequest::default()).await.unwrap_err();
        client.read_surviving_recovery_certificate(operator::ReadSurvivingRecoveryCertificateRequest::default()).await.unwrap_err();
        client.fence_region_loss(operator::FenceRegionLossRequest::default()).await.unwrap_err();
        client.import_region_loss(operator::RegionRecoveryImportRequest::default()).await.unwrap_err();
        client.record_destroyed_region(operator::RecordDestroyedRegionRequest::default()).await.unwrap_err();
        client.release_region_import(operator::ReleaseRegionImportRequest::default()).await.unwrap_err();
        client.set_cell_account(operator::SetCellAccountRequest::default()).await.unwrap_err();
        client.get_cell_account(operator::GetCellAccountRequest::default()).await.unwrap_err();
        client.list_cell_accounts(operator::ListCellAccountsRequest::default()).await.unwrap_err();
        client.resolve_fence_actor(operator::ResolveFenceActorRequest::default()).await.unwrap_err();
        client.rebuild_fence_registers(operator::RebuildFenceRegistersRequest::default()).await.unwrap_err();
        client.read_fence_rebuild(operator::ReadFenceRebuildRequest::default()).await.unwrap_err();
        client.dispose_fence_rebuild_member(operator::DisposeFenceRebuildMemberRequest::default()).await.unwrap_err();
        client.retire_pool(operator::RetirePoolRequest::default()).await.unwrap_err();
        client.read_grant_roots(operator::ReadGrantRootsRequest::default()).await.unwrap_err();
        client.register_grant_root(operator::RegisterGrantRootRequest::default()).await.unwrap_err();
        client.remove_grant_root(operator::RemoveGrantRootRequest::default()).await.unwrap_err();
        client.widen_grant_root(operator::WidenGrantRootRequest::default()).await.unwrap_err();
        client.revoke_principal(operator::RevokePrincipalRequest::default()).await.unwrap_err();
        client.swap_fence_lineage(operator::SwapFenceLineageRequest::default()).await.unwrap_err();
        client.admin(operator::AdminRequest::default()).await.unwrap_err();
        client.move_database(operator::MoveRequest::default()).await.unwrap_err();
        client.drain(operator::DrainRequest::default()).await.unwrap_err();
        client.finish_block(operator::FinishBlockRequest::default()).await.unwrap_err();
        client.set_reservation_limits(operator::SetReservationLimitsRequest::default()).await.unwrap_err();
        client.read_store_admission(operator::ReadStoreAdmissionRequest::default()).await.unwrap_err();
        client.set_store_admission(operator::SetStoreAdmissionRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            operator_paths::READ_CELL_RECOVERY,
            operator_paths::READ_SURVIVING_RECOVERY_CERTIFICATE,
            operator_paths::FENCE_REGION_LOSS,
            operator_paths::IMPORT_REGION_LOSS,
            operator_paths::RECORD_DESTROYED_REGION,
            operator_paths::RELEASE_REGION_IMPORT,
            operator_paths::SET_CELL_ACCOUNT,
            operator_paths::GET_CELL_ACCOUNT,
            operator_paths::LIST_CELL_ACCOUNTS,
            operator_paths::RESOLVE_FENCE_ACTOR,
            operator_paths::REBUILD_FENCE_REGISTERS,
            operator_paths::READ_FENCE_REBUILD,
            operator_paths::DISPOSE_FENCE_REBUILD_MEMBER,
            operator_paths::RETIRE_POOL,
            operator_paths::READ_GRANT_ROOTS,
            operator_paths::REGISTER_GRANT_ROOT,
            operator_paths::REMOVE_GRANT_ROOT,
            operator_paths::WIDEN_GRANT_ROOT,
            operator_paths::REVOKE_PRINCIPAL,
            operator_paths::SWAP_FENCE_LINEAGE,
            operator_paths::ADMIN,
            operator_paths::MOVE,
            operator_paths::DRAIN,
            operator_paths::FINISH_BLOCK,
            operator_paths::SET_RESERVATION_LIMITS,
            operator_paths::READ_STORE_ADMISSION,
            operator_paths::SET_STORE_ADMISSION,
        ]);
    }

    #[test]
    fn each_path_names_its_service() {
        for path in [data_paths::READ, data_paths::SUBMIT, data_paths::CAPABILITIES] {
            assert!(path.starts_with(&format!("/{}/", data_paths::SERVICE)));
        }
        for path in [cell_paths::HEADS, cell_paths::WATCH_SESSION, cell_paths::RESUME] {
            assert!(path.starts_with(&format!("/{}/", cell_paths::SERVICE)));
        }
        for path in [
            admin_paths::CREATE_DATABASE, admin_paths::DELETE_DATABASE, admin_paths::FORK_DATABASE,
            admin_paths::RESTORE_DATABASE, admin_paths::SUSPEND_DATABASE, admin_paths::RESUME_DATABASE,
        ] {
            assert!(path.starts_with(&format!("/{}/", admin_paths::SERVICE)));
        }
    }
}
