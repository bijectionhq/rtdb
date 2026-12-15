//! The client-facing gRPC contract of `rtdb.data.v1`, `rtdb.cell.v1` and `rtdb.admin.v1`'s installation administration
//! (Pass N §3.3, DEVIATIONS item 10).
//!
//! The services are tonic gRPC on one HTTP/2 connection per pool, routed by path.
//! [`DataClient`] and [`CellClient`] are the clients Bijection depends on: hand-written over
//! `tonic::client::Grpc` with the prost codec, one method per RPC, over any `GrpcService` (a `tonic` channel,
//! or an in-process service in tests).
//! The capability chain (`x-rtdb-capability-chain`) and `authorization` stay request metadata; the current
//! database name and the writer epoch are typed request fields.

use tonic::{
    IntoRequest, IntoStreamingRequest, Response, Status,
    client::{Grpc, GrpcService},
    codec::Streaming,
    codegen::{Body, Bytes, StdError, http::uri::PathAndQuery},
};
use crate::evidence::retired_wire::CheckedReplyCodec;

use rtdb_wire::admin::v1 as admin;
use tonic_prost::ProstCodec;

use crate::{cell::v1 as cell, data::v1 as data};

/// gRPC paths of `rtdb.data.v1.Data`.
pub mod data_paths {
    pub const SERVICE: &str = "rtdb.data.v1.Data";
    pub const READ: &str = "/rtdb.data.v1.Data/Read";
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
    pub const READ_GLOBAL_GENERATIONS: &str = "/rtdb.data.v1.Data/ReadGlobalGenerations";
    pub const LIST_FENCE_ENROLLMENTS: &str = "/rtdb.data.v1.Data/ListFenceEnrollments";
    pub const SWAP_FENCE_LINEAGE: &str = "/rtdb.data.v1.Data/SwapFenceLineage";
    pub const READ_FENCE_ACTOR: &str = "/rtdb.data.v1.Data/ReadFenceActor";
    pub const SUBMIT: &str = "/rtdb.data.v1.Data/Submit";
    pub const ADMIT_PUBLICATION_PART: &str = "/rtdb.data.v1.Data/AdmitPublicationPart";
    pub const PUBLISH: &str = "/rtdb.data.v1.Data/Publish";
    pub const PUBLISH_PAGES: &str = "/rtdb.data.v1.Data/PublishPages";
    pub const ABANDON: &str = "/rtdb.data.v1.Data/Abandon";
    pub const CHANGES: &str = "/rtdb.data.v1.Data/Changes";
    pub const SEALED_CHANGES: &str = "/rtdb.data.v1.Data/SealedChanges";
    pub const SEALED_READ: &str = "/rtdb.data.v1.Data/SealedRead";
    pub const LOOKUP_REACTION_LAYOUT: &str = "/rtdb.data.v1.Data/LookupReactionLayout";
    pub const LOOKUP_REACTION_LANE: &str = "/rtdb.data.v1.Data/LookupReactionLane";
    pub const PENDING_ROW_DUES: &str = "/rtdb.data.v1.Data/PendingRowDues";
    pub const REACTION_DEBT: &str = "/rtdb.data.v1.Data/ReactionDebt";
    pub const PIN_FEED: &str = "/rtdb.data.v1.Data/PinFeed";
    pub const RELEASE_FEED_PIN: &str = "/rtdb.data.v1.Data/ReleaseFeedPin";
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
    pub const READ_CELL_RECOVERY: &str = "/rtdb.cell.v1.Cell/ReadCellRecovery";
    pub const READ_SURVIVING_RECOVERY_CERTIFICATE: &str = "/rtdb.cell.v1.Cell/ReadSurvivingRecoveryCertificate";
    pub const FENCE_REGION_LOSS: &str = "/rtdb.cell.v1.Cell/FenceRegionLoss";
    pub const IMPORT_REGION_LOSS: &str = "/rtdb.cell.v1.Cell/ImportRegionLoss";
    pub const HEADS: &str = "/rtdb.cell.v1.Cell/Heads";
    pub const SEALS_AFTER: &str = "/rtdb.cell.v1.Cell/SealsAfter";
    pub const RESTORE_CHAIN: &str = "/rtdb.cell.v1.Cell/RestoreChain";
    pub const FORK_FILTER_OPENING: &str = "/rtdb.cell.v1.Cell/ForkFilterOpening";
    pub const GRANT_ROOTS: &str = "/rtdb.cell.v1.Cell/GrantRoots";
    pub const SET_CELL_ACCOUNT: &str = "/rtdb.cell.v1.Cell/SetCellAccount";
    pub const GET_CELL_ACCOUNT: &str = "/rtdb.cell.v1.Cell/GetCellAccount";
    pub const RESOLVE_FENCE_ACTOR: &str = "/rtdb.cell.v1.Cell/ResolveFenceActor";
    pub const REBUILD_FENCE_REGISTERS: &str = "/rtdb.cell.v1.Cell/RebuildFenceRegisters";
    pub const READ_FENCE_REBUILD: &str = "/rtdb.cell.v1.Cell/ReadFenceRebuild";
    pub const DISPOSE_FENCE_REBUILD_MEMBER: &str = "/rtdb.cell.v1.Cell/DisposeFenceRebuildMember";
    pub const LIST_CELL_ACCOUNTS: &str = "/rtdb.cell.v1.Cell/ListCellAccounts";
    pub const ROTATE_GRANT_ROOT: &str = "/rtdb.cell.v1.Cell/RotateGrantRoot";
    pub const FEED_POSITION: &str = "/rtdb.cell.v1.Cell/FeedPosition";
    pub const POOL_WATCH: &str = "/rtdb.cell.v1.Cell/PoolWatch";
    pub const POOL_HEAD_REPLAY: &str = "/rtdb.cell.v1.Cell/PoolHeadReplay";
    pub const ARMED_DEADLINES: &str = "/rtdb.cell.v1.Cell/ArmedDeadlines";
    pub const PENDING_OWNER_COUNTER_WAKES: &str = "/rtdb.cell.v1.Cell/PendingOwnerCounterWakes";
    pub const FIRED_DEADLINES: &str = "/rtdb.cell.v1.Cell/FiredDeadlines";
    pub const SERVING_SCOPE: &str = "/rtdb.cell.v1.Cell/ServingScope";
    pub const ROUTE: &str = "/rtdb.cell.v1.Cell/Route";
    pub const RETIRE_POOL: &str = "/rtdb.cell.v1.Cell/RetirePool";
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
    pub const RESUME: &str = "/rtdb.cell.v1.Cell/Resume";
}

/// gRPC paths of `rtdb.admin.v1.Admin`.
pub mod admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.Admin";
    pub const CREATE_INSTALLATION: &str = "/rtdb.admin.v1.Admin/CreateInstallation";
    pub const DELETE_INSTALLATION: &str = "/rtdb.admin.v1.Admin/DeleteInstallation";
    pub const READ_GRANT_ROOTS: &str = "/rtdb.admin.v1.Admin/ReadGrantRoots";
    pub const REGISTER_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/RegisterGrantRoot";
    pub const REMOVE_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/RemoveGrantRoot";
    pub const REVOKE_PRINCIPAL: &str = "/rtdb.admin.v1.Admin/RevokePrincipal";
    pub const WIDEN_GRANT_ROOT: &str = "/rtdb.admin.v1.Admin/WidenGrantRoot";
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
            inner: Grpc<T>,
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
                Self { inner: Grpc::new(inner) }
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
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(data_paths::READ), CheckedReplyCodec::new()).await
    }

    /// One submit session in request order. Each request may first emit advisory `Decided` progress.
    /// A subsequent speculative read in that generation observes the decision at its position or later.
    /// A terminal `Applied`, `Validated` or `Refusal` completes the request, and a session-ending refusal closes the stream.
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

    unary!(read_index, data_paths::READ_INDEX, data::ReadIndexRequest, data::ReadIndexReply);
    unary!(family_relay_capabilities, data_paths::FAMILY_RELAY_CAPABILITIES, data::Empty, data::Capabilities);
    unary!(family_member_page, data_paths::FAMILY_MEMBER_PAGE, data::FamilyMemberPageRequest, data::FamilyMemberPageReply);
    unary!(descendant_binding_probe, data_paths::DESCENDANT_BINDING_PROBE, data::DescendantBindingProbeRequest, data::DescendantBindingProbeReply);
    unary!(place, data_paths::PLACE, data::PlaceRequest, data::PlaceReply);
    unary!(read_fences, data_paths::READ_FENCES, data::ReadFencesRequest, data::FencePage);
    unary!(watch_index_coverage, data_paths::WATCH_INDEX_COVERAGE, data::WatchIndexCoverageRequest, data::WatchIndexCoverageReply);
    unary!(lookup_reaction_layout, data_paths::LOOKUP_REACTION_LAYOUT, data::LookupReactionLayoutRequest, data::LookupReactionLayoutReply);
    unary!(reaction_debt, data_paths::REACTION_DEBT, data::ReactionDebtRequest, data::ReactionDebtReply);
    unary!(lookup_reaction_lane, data_paths::LOOKUP_REACTION_LANE, data::LookupReactionLaneRequest, data::LookupReactionLaneReply);
    unary!(owner_counter_page, data_paths::OWNER_COUNTER_PAGE, data::OwnerCounterPageRequest, data::OwnerCounterPage);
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
    unary!(handoff, data_paths::HANDOFF, data::HandoffRequest, data::HandoffReply);
    unary!(erase_status, data_paths::ERASE_STATUS, data::EraseStatusRequest, data::EraseStatusReply);
    unary!(read_recovery_certificate, data_paths::READ_RECOVERY_CERTIFICATE, data::ReadRecoveryCertificateRequest, data::ReadRecoveryCertificateReply);
    unary!(retained_footprint, data_paths::RETAINED_FOOTPRINT, data::RetainedFootprintRequest, data::RetainedFootprintReply);
    unary!(retained_floor, data_paths::RETAINED_FLOOR, data::RetainedFloorRequest, data::RetainedFloorReply);
    unary!(restorable_floors, data_paths::RESTORABLE_FLOORS, data::RestorableFloorsRequest, data::RestorableFloorsReply);
    unary!(raise_floor, data_paths::RAISE_FLOOR, data::RaiseFloorRequest, data::RaiseFloorReply);
    unary!(admit_publication_part, data_paths::ADMIT_PUBLICATION_PART, data::AdmitPublicationPartRequest, data::AdmitPublicationPartReply);
    unary!(publish, data_paths::PUBLISH, data::PublishRequest, data::SubmitReply);

    /// Publishes one manifest and returns bounded slices of the retained reply.
    pub async fn publish_pages(
        &mut self, request: impl IntoRequest<data::PublishRequest>,
    ) -> Result<Response<Streaming<data::PublicationReplyPage>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(request.into_request(), PathAndQuery::from_static(data_paths::PUBLISH_PAGES), CheckedReplyCodec::new()).await
    }

    unary!(abandon, data_paths::ABANDON, data::AbandonRequest, data::AbandonReply);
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
    unary!(set_cell_account, cell_paths::SET_CELL_ACCOUNT, cell::SetCellAccountRequest, cell::SetCellAccountReply);
    unary!(get_cell_account, cell_paths::GET_CELL_ACCOUNT, cell::GetCellAccountRequest, cell::GetCellAccountReply);
    unary!(
        /// The stable fence actor digest of one identity in this Cell, on the control listener only.
        resolve_fence_actor, cell_paths::RESOLVE_FENCE_ACTOR, cell::ResolveFenceActorRequest, cell::ResolveFenceActorReply
    );
    unary!(
        /// Rebuilds one declared-lost fence lineage and answers its frozen census, on the control listener only.
        rebuild_fence_registers, cell_paths::REBUILD_FENCE_REGISTERS, cell::RebuildFenceRegistersRequest, cell::FenceRebuildReply
    );
    unary!(
        /// One page of a rebuild's census and disposal receipts by rebuild id, on the control listener only.
        read_fence_rebuild, cell_paths::READ_FENCE_REBUILD, cell::ReadFenceRebuildRequest, cell::FenceRebuildReply
    );
    unary!(
        /// Disposes one member of a frozen census and returns its durable receipt, on the control listener only.
        dispose_fence_rebuild_member, cell_paths::DISPOSE_FENCE_REBUILD_MEMBER, cell::DisposeFenceRebuildMemberRequest,
        cell::FenceRebuildDisposal
    );
    unary!(list_cell_accounts, cell_paths::LIST_CELL_ACCOUNTS, cell::ListCellAccountsRequest, cell::ListCellAccountsReply);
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
        /// Where a database lives: its pool and RTDB's route generation, answered by any node of the cell.
        database_route, cell_paths::ROUTE, cell::RouteRequest, cell::RouteReply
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
    unary!(retire_pool, cell_paths::RETIRE_POOL, cell::RetirePoolRequest, cell::RetirePoolReply);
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
    unary!(resume, cell_paths::RESUME, cell::ResumeRequest, cell::ResumeReply);
    unary!(read_cell_recovery, cell_paths::READ_CELL_RECOVERY, cell::ReadCellRecoveryRequest, cell::ReadCellRecoveryReply);
    unary!(read_surviving_recovery_certificate, cell_paths::READ_SURVIVING_RECOVERY_CERTIFICATE,
        cell::ReadSurvivingRecoveryCertificateRequest, cell::ReadSurvivingRecoveryCertificateReply);
    unary!(fence_region_loss, cell_paths::FENCE_REGION_LOSS, cell::FenceRegionLossRequest, cell::RegionLossWriterFence);
    unary!(import_region_loss, cell_paths::IMPORT_REGION_LOSS, cell::RegionRecoveryImportRequest, cell::DeclaredLossBirth);
}

client!(
    /// The client of `rtdb.admin.v1.Admin`'s installation administration, on a pool's listener. The grant-root reads
    /// and edits the package also declares are [`RootAdminClient`]'s.
    AdminClient, ProstCodec, ProstCodec::new
);

impl<T> AdminClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(create_installation, admin_paths::CREATE_INSTALLATION, admin::CreateInstallationRequest, admin::Installation);
    unary!(delete_installation, admin_paths::DELETE_INSTALLATION, admin::DeleteInstallationRequest, admin::ErasureProof);
}

client!(
    /// The trust administration client, served only on connections admitted with a certificate of the cell's control pool.
    RootAdminClient, ProstCodec, ProstCodec::new
);

impl<T> RootAdminClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(read_grant_roots, admin_paths::READ_GRANT_ROOTS, admin::ReadGrantRootsRequest, admin::GrantRootSet);
    unary!(register_grant_root, admin_paths::REGISTER_GRANT_ROOT, admin::RegisterGrantRootRequest, admin::GrantRootsEdited);
    unary!(widen_grant_root, admin_paths::WIDEN_GRANT_ROOT, admin::WidenGrantRootRequest, admin::GrantRootsEdited);
    unary!(remove_grant_root, admin_paths::REMOVE_GRANT_ROOT, admin::RemoveGrantRootRequest, admin::GrantRootsEdited);
    unary!(revoke_principal, admin_paths::REVOKE_PRINCIPAL, admin::RevokePrincipalRequest, admin::PrincipalRevoked);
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
        client.admit_publication_part(data::AdmitPublicationPartRequest::default()).await.unwrap_err();
        client.publish(data::PublishRequest::default()).await.unwrap_err();
        client.publish_pages(data::PublishRequest::default()).await.unwrap_err();
        client.abandon(data::AbandonRequest::default()).await.unwrap_err();
        client.sealed_changes(data::SealedChangesRequest::default()).await.unwrap_err();
        client.sealed_read(data::SealedReadRequest::default()).await.unwrap_err();
        client.pending_row_dues(data::PendingRowDuesRequest::default()).await.unwrap_err();
        client.reaction_debt(data::ReactionDebtRequest::default()).await.unwrap_err();
        client.pin_feed(data::PinFeedRequest::default()).await.unwrap_err();
        client.release_feed_pin(data::ReleaseFeedPinRequest::default()).await.unwrap_err();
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
            data_paths::CHANGES, data_paths::READ, data_paths::SUBMIT, data_paths::ADMIT_PUBLICATION_PART, data_paths::PUBLISH, data_paths::PUBLISH_PAGES, data_paths::ABANDON,
            data_paths::SEALED_CHANGES, data_paths::SEALED_READ,
            data_paths::PENDING_ROW_DUES, data_paths::REACTION_DEBT, data_paths::PIN_FEED, data_paths::RELEASE_FEED_PIN, data_paths::HANDOFF,
            data_paths::ERASE_STATUS, data_paths::READ_RECOVERY_CERTIFICATE,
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
        client.set_cell_account(cell::SetCellAccountRequest::default()).await.unwrap_err();
        client.get_cell_account(cell::GetCellAccountRequest::default()).await.unwrap_err();
        client.list_cell_accounts(cell::ListCellAccountsRequest::default()).await.unwrap_err();
        client.rotate_grant_root(cell::RotateGrantRootRequest::default()).await.unwrap_err();
        client.feed_position(cell::FeedPositionRequest::default()).await.unwrap_err();
        client.pool_watch(cell::PoolWatchRequest::default()).await.unwrap_err();
        client.pool_head_replay(cell::PoolHeadReplayRequest::default()).await.unwrap_err();
        client.armed_deadlines(cell::ArmedDeadlinesRequest::default()).await.unwrap_err();
        client.fired_deadlines(cell::FiredDeadlinesRequest::default()).await.unwrap_err();
        client.serving_scope(cell::ServingScopeRequest::default()).await.unwrap_err();
        client.database_route(cell::RouteRequest::default()).await.unwrap_err();
        client.route_changes(cell::RouteChangesRequest::default()).await.unwrap_err();
        client.route_snapshot(cell::RouteSnapshotRequest::default()).await.unwrap_err();
        client.pool_envelope(cell::PoolEnvelopeRequest::default()).await.unwrap_err();
        client.retire_pool(cell::RetirePoolRequest::default()).await.unwrap_err();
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
        client.resume(cell::ResumeRequest::default()).await.unwrap_err();
        client.read_cell_recovery(cell::ReadCellRecoveryRequest::default()).await.unwrap_err();
        client.read_surviving_recovery_certificate(cell::ReadSurvivingRecoveryCertificateRequest::default()).await.unwrap_err();
        client.fence_region_loss(cell::FenceRegionLossRequest::default()).await.unwrap_err();
        client.import_region_loss(cell::RegionRecoveryImportRequest::default()).await.unwrap_err();
        client.resolve_fence_actor(cell::ResolveFenceActorRequest::default()).await.unwrap_err();
        client.rebuild_fence_registers(cell::RebuildFenceRegistersRequest::default()).await.unwrap_err();
        client.read_fence_rebuild(cell::ReadFenceRebuildRequest::default()).await.unwrap_err();
        client.dispose_fence_rebuild_member(cell::DisposeFenceRebuildMemberRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            cell_paths::WATCH_SESSION, cell_paths::HEADS, cell_paths::SEALS_AFTER, cell_paths::RESTORE_CHAIN,
            cell_paths::FORK_FILTER_OPENING, cell_paths::GRANT_ROOTS, cell_paths::SET_CELL_ACCOUNT,
            "/rtdb.cell.v1.Cell/GetCellAccount", "/rtdb.cell.v1.Cell/ListCellAccounts",
            cell_paths::ROTATE_GRANT_ROOT, cell_paths::FEED_POSITION, cell_paths::POOL_WATCH,
            cell_paths::POOL_HEAD_REPLAY, cell_paths::ARMED_DEADLINES, cell_paths::FIRED_DEADLINES, cell_paths::SERVING_SCOPE, cell_paths::ROUTE, cell_paths::ROUTE_CHANGES, cell_paths::ROUTE_SNAPSHOT, cell_paths::POOL_ENVELOPE, cell_paths::RETIRE_POOL, cell_paths::CONFIRM_SCOPES,
            cell_paths::CREATE,
            cell_paths::DROP, cell_paths::FORK, cell_paths::DISCARD_FORK, cell_paths::ATTACH, cell_paths::RESTORE,
            cell_paths::SEAL_TERMINAL, cell_paths::SUSPEND, cell_paths::READ_SUSPENSION, cell_paths::RESUME,
            cell_paths::READ_CELL_RECOVERY, cell_paths::READ_SURVIVING_RECOVERY_CERTIFICATE,
            cell_paths::FENCE_REGION_LOSS, cell_paths::IMPORT_REGION_LOSS, cell_paths::RESOLVE_FENCE_ACTOR,
            cell_paths::REBUILD_FENCE_REGISTERS, cell_paths::READ_FENCE_REBUILD, cell_paths::DISPOSE_FENCE_REBUILD_MEMBER,
        ]);
    }

    #[tokio::test]
    async fn every_deployment_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = AdminClient::new(service);
        client.create_installation(admin::CreateInstallationRequest::default()).await.unwrap_err();
        client.delete_installation(admin::DeleteInstallationRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [admin_paths::CREATE_INSTALLATION, admin_paths::DELETE_INSTALLATION]);
    }

    #[tokio::test]
    async fn every_trust_admin_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = RootAdminClient::new(service);
        client.read_grant_roots(admin::ReadGrantRootsRequest::default()).await.unwrap_err();
        client.register_grant_root(admin::RegisterGrantRootRequest::default()).await.unwrap_err();
        client.widen_grant_root(admin::WidenGrantRootRequest::default()).await.unwrap_err();
        client.remove_grant_root(admin::RemoveGrantRootRequest::default()).await.unwrap_err();
        client.revoke_principal(admin::RevokePrincipalRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            admin_paths::READ_GRANT_ROOTS, admin_paths::REGISTER_GRANT_ROOT, admin_paths::WIDEN_GRANT_ROOT,
            admin_paths::REMOVE_GRANT_ROOT, admin_paths::REVOKE_PRINCIPAL,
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
            admin_paths::CREATE_INSTALLATION, admin_paths::DELETE_INSTALLATION, admin_paths::READ_GRANT_ROOTS,
            admin_paths::REGISTER_GRANT_ROOT, admin_paths::REMOVE_GRANT_ROOT, admin_paths::WIDEN_GRANT_ROOT,
            admin_paths::REVOKE_PRINCIPAL,
        ] {
            assert!(path.starts_with(&format!("/{}/", admin_paths::SERVICE)));
        }
    }
}
