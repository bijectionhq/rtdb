//! Database calls, lifecycle administration and authenticated peer routing.
//! (Pass N §3.3, DEVIATIONS item 10).
//!
//! Pool services share an HTTP/2 connection per pool.
//! [`PeerPortClient`] requires the authenticated ingress connection.
//! [`OperatorClient`] uses a separate mutual TLS connection to Control for `rtdb.operator.v1`.
//! [`RtdbClient`] and [`AdminClient`] are the clients Bijection depends on: hand-written over
//! `tonic::client::Grpc` with the prost codec, one method per RPC, over any `GrpcService` (a `tonic` channel,
//! or an in-process service in tests).
//! `authorization` stays request metadata; the current
//! database name and the writer epoch are typed request fields.
//! An answer that ends without its gRPC status is an error here (`whole_stream`), never the end of a whole one.

use futures::StreamExt;
use crate::v1;
use tonic::{
    IntoRequest, IntoStreamingRequest, Response, Status,
    client::{Grpc, GrpcService},
    codec::Streaming,
    codegen::{Body, Bytes, StdError, http::uri::PathAndQuery},
};
use crate::evidence::retired_wire::{Affordable, CheckedReplyCodec};

use rtdb_wire::admin::v1 as admin;

use crate::{v1::tables as data, operator::v1 as operator};
use rtdb_wire::{rtdb_paths, peer_paths, whole_stream::WholeAnswers};

/// gRPC paths of `rtdb.admin.v1.Admin`.
pub mod admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.Admin";
    pub const DATABASE_STATUS: &str = "/rtdb.admin.v1.Admin/DatabaseStatus";
    pub const ADVANCE_RETENTION_FLOOR: &str = "/rtdb.admin.v1.Admin/AdvanceRetentionFloor";
    pub const CREATE_DATABASE: &str = "/rtdb.admin.v1.Admin/CreateDatabase";
    pub const DELETE_DATABASE: &str = "/rtdb.admin.v1.Admin/DeleteDatabase";
    pub const FORK_DATABASE: &str = "/rtdb.admin.v1.Admin/ForkDatabase";
    pub const RESTORE_DATABASE: &str = "/rtdb.admin.v1.Admin/RestoreDatabase";
    pub const SUSPEND_DATABASE: &str = "/rtdb.admin.v1.Admin/SuspendDatabase";
    pub const RESUME_DATABASE: &str = "/rtdb.admin.v1.Admin/ResumeDatabase";
}

/// gRPC paths of `rtdb.admin.v1.RegionAdmin`, which Control serves to operators.
pub mod region_admin_paths {
    pub const SERVICE: &str = "rtdb.admin.v1.RegionAdmin";
    pub const FAILOVER_REGION: &str = "/rtdb.admin.v1.RegionAdmin/FailoverRegion";
}

macro_rules! control_methods {
    ($visit:ident) => {
        $visit! {
            create CREATE Create(CreateRequest) -> Creation,
            drop_database DROP Drop(DropRequest) -> Completed,
            fork FORK Fork(ForkRequest) -> Creation,
            restore RESTORE Restore(RestoreRequest) -> Restoration,
            move_pool MOVE_POOL MovePool(MovePoolRequest) -> RouteResult,
            declare_loss DECLARE_LOSS DeclareLoss(DeclareLossRequest) -> Creation,
            route ROUTE Route(RouteRequest) -> RouteResult,
            set_history_window SET_HISTORY_WINDOW SetHistoryWindow(SetHistoryWindowRequest) -> HistoryResult,
            restore_points RESTORE_POINTS RestorePoints(NameRequest) -> PointsResult,
            resolve RESOLVE Resolve(NameRequest) -> Resolved,
            read_stale_work_bound READ_STALE_WORK_BOUND ReadStaleWorkBound(FounderRequest) -> StaleWorkBound,
            raise_stale_work_bound RAISE_STALE_WORK_BOUND RaiseStaleWorkBound(RaiseBoundRequest) -> StaleWorkBound,
            rotate_founder_trust ROTATE_FOUNDER_TRUST RotateFounderTrust(RotateTrustRequest) -> TrustRotated,
            read_quarantine READ_QUARANTINE ReadQuarantine(NameRequest) -> QuarantineResult,
            read_lost_erases READ_LOST_ERASES ReadLostErases(NameRequest) -> LostErasesResult,
            accept_quarantine ACCEPT_QUARANTINE AcceptQuarantine(AcceptQuarantineRequest) -> Completed,
            pool_signer POOL_SIGNER PoolSigner(PoolSignerRequest) -> Signer,
            members MEMBERS Members(MembersRequest) -> Membership,
            settle_member SETTLE_MEMBER SettleMember(SettleMemberRequest) -> SettledMember,
            read_pool_kek READ_POOL_KEK ReadPoolKek(PoolRequest) -> PoolKek,
            rotate_pool_kek ROTATE_POOL_KEK RotatePoolKek(RotatePoolKekRequest) -> KekOrder,
            set_account SET_ACCOUNT SetAccount(SetAccountRequest) -> AccountEdit,
            list_accounts LIST_ACCOUNTS ListAccounts(ListAccountsRequest) -> Accounts,
            read_store_admission READ_STORE_ADMISSION ReadStoreAdmission(Empty) -> StoreAdmission,
            set_store_admission SET_STORE_ADMISSION SetStoreAdmission(SetStoreAdmissionRequest) -> StoreAdmission,
        }
    };
}

pub mod operator_paths {
    pub const SERVICE: &str = "rtdb.operator.v1.Operator";
    pub const RETIRE_POOL: &str = "/rtdb.operator.v1.Operator/RetirePool";
    macro_rules! paths {
        ($($method:ident $path:ident $rpc:ident($input:ident) -> $output:ident,)*) => {
            $(pub const $path: &str = concat!("/rtdb.operator.v1.Operator/", stringify!($rpc));)*
        };
    }
    control_methods!(paths);
    pub const MOVE: &str = "/rtdb.operator.v1.Operator/Move";
    pub const DRAIN: &str = "/rtdb.operator.v1.Operator/Drain";
    pub const FINISH_BLOCK: &str = "/rtdb.operator.v1.Operator/FinishBlock";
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
            /// Reads replies up to [`rtdb_wire::limits::MAX_MESSAGE_BYTES`], the largest that a service sends.
            pub fn new(inner: T) -> Self {
                Self { inner: Grpc::new(WholeAnswers::of(inner)).max_decoding_message_size(rtdb_wire::limits::MAX_MESSAGE_BYTES) }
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

/// A complete keyed read and the only row type that may answer it.
pub trait ReadLookup {
    type Rows;
    fn lookup(self) -> crate::v1::query_request::Lookup;
    fn rows(rows: data::lookup_rows::Rows) -> Option<Self::Rows>;
}

impl ReadLookup for data::IndexedQuery {
    type Rows = data::CertifiedIndex;
    fn lookup(self) -> crate::v1::query_request::Lookup { crate::v1::query_request::Lookup::Indexed(self) }
    fn rows(rows: data::lookup_rows::Rows) -> Option<Self::Rows> {
        let data::lookup_rows::Rows::Indexed(index) = rows else { return None };
        Some(index)
    }
}

macro_rules! system_tables {
    ($($keys:ident => $table:literal, $arm:ident, $rows:ident;)+) => {
        impl data::system_query::Keys {
            pub fn table(&self) -> &'static str {
                match self { $(Self::$arm(_) => $table,)+ }
            }
        }
        $(
            impl ReadLookup for data::$keys {
                type Rows = data::$rows;
                fn lookup(self) -> crate::v1::query_request::Lookup {
                    let keys = data::system_query::Keys::$arm(self);
                    crate::v1::query_request::Lookup::System(data::SystemQuery { table: keys.table().into(), keys: Some(keys) })
                }
                fn rows(rows: data::lookup_rows::Rows) -> Option<Self::Rows> {
                    let data::lookup_rows::Rows::$arm(rows) = rows else { return None };
                    Some(rows)
                }
            }
        )+
    };
}

system_tables! {
    EraseStatusRequest => "rtdb.sys.erasure_status", ErasureStatus, EraseStatusReply;
    RetainedFloorRequest => "rtdb.sys.retained_floor", RetainedFloor, RetainedFloorReply;
}

client!(
    /// The client of the transactional data service.
    RtdbClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> RtdbClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    /// One read: its pages at one admitted cut, through the terminal page, or one refusal.
    pub async fn read(&mut self, request: impl IntoRequest<crate::v1::QueryRequest>) -> Result<Response<Streaming<crate::v1::QueryFrame>>, Status> {
        self.read_within(request, |_, _| true).await
    }

    /// The same read for a caller that bounds what one answer may take of its memory.
    pub async fn read_within(
        &mut self, request: impl IntoRequest<crate::v1::QueryRequest>, affordable: Affordable,
    ) -> Result<Response<Streaming<crate::v1::QueryFrame>>, Status> {
        self.ready().await?;
        self.inner.server_streaming(
            request.into_request(), PathAndQuery::from_static(rtdb_paths::QUERY), CheckedReplyCodec::within(affordable),
        ).await
    }

    /// One atomic batch. Losing the receipt leaves its original retry identity open.
    pub async fn transact(&mut self, request: impl IntoRequest<crate::v1::TransactRequest>) -> Result<Response<v1::Receipt>, Status> {
        self.ready().await?;
        let request = request.into_request();
        self.inner.unary(request, PathAndQuery::from_static(rtdb_paths::TRANSACT), CheckedReplyCodec::new()).await
    }

    /// The decision recorded under a bounded transaction key.
    pub async fn tx_status(&mut self, request: impl IntoRequest<v1::TxStatusRequest>) -> Result<Response<v1::Receipt>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(rtdb_paths::TX_STATUS), CheckedReplyCodec::new()).await
    }

    pub async fn history_pin(
        &mut self, request: impl IntoRequest<data::HistoryPinOrder>,
    ) -> Result<Response<data::HistoryPinReceipt>, Status> {
        let request = request.into_request().map(|order| v1::TransactRequest {
            history_pin: Some(order), ..Default::default()
        });
        let (metadata, receipt, extensions) = self.transact(request).await?.into_parts();
        let Some(v1::receipt::Outcome::HistoryPin(pin)) = receipt.outcome else {
            return Err(Status::data_loss("Expected a history pin receipt"));
        };
        Ok(Response::from_parts(metadata, pin, extensions))
    }

    /// One typed change feed: its first command opens it, each later one registers, renews or unregisters one interest
    /// under that interest's own authority, and the server pushes pages, registration, renewal and end answers per
    /// interest, and a final refusal or restore marker.
    pub async fn changes(
        &mut self,
        commands: impl IntoStreamingRequest<Message = crate::v1::ChangesRequest>,
    ) -> Result<Response<Streaming<crate::v1::ChangesFrame>>, Status> {
        let request = commands.into_streaming_request().map(StreamExt::boxed);
        self.ready().await?;
        self.inner.streaming(request, PathAndQuery::from_static(rtdb_paths::CHANGES), CheckedReplyCodec::new()).await
    }

    /// Consume exactly one keyed answer and its final status. Preserve relay evidence on the response.
    pub async fn read_lookup<Q: ReadLookup>(&mut self, request: tonic::Request<Q>) -> Result<Response<Q::Rows>, Status> {
        let request = request.map(|query| crate::v1::QueryRequest { lookup: Some(query.lookup()), ..Default::default() });
        let mut response = self.read(request).await?;
        let missing = || Status::data_loss("Expected exactly one matching Read lookup result");
        let reply = response.get_mut().message().await?.ok_or_else(missing)?;
        let Some(crate::v1::query_frame::Outcome::Lookup(result)) = reply.outcome else { return Err(missing()) };
        let rows = result.rows.and_then(Q::rows).ok_or_else(missing)?;
        if response.get_mut().message().await?.is_some() { return Err(missing()); }
        Ok(response.map(|_| rows))
    }

    /// Switch the same authenticated relay to the administrative service.
    pub fn into_admin(self) -> AdminClient<T> { AdminClient { inner: self.inner } }

    pub async fn capabilities(&mut self, request: impl IntoRequest<v1::CapabilitiesRequest>) -> Result<Response<v1::Capabilities>, Status> {
        self.ready().await?;
        self.inner.unary(request.into_request(), PathAndQuery::from_static(rtdb_paths::CAPABILITIES),
            CheckedReplyCodec::new()).await
    }
}

client!(
    /// The router's directory client on the authenticated pool peer connection.
    PeerPortClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> PeerPortClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(feed_position, peer_paths::FEED_POSITION, crate::peer::directory::v1::FeedPositionRequest, crate::peer::directory::v1::FeedPositionReply);
    unary!(
        /// One poll of the pool feed.
        pool_watch, peer_paths::POOL_WATCH, crate::peer::directory::v1::PoolWatchRequest, crate::peer::directory::v1::PoolWatchReply
    );
    unary!(
        /// Where a database lives: its pool and RTDB's route generation, answered by any node of the cell.
        database_route, peer_paths::ROUTE, crate::peer::directory::v1::RouteRequest, crate::peer::directory::v1::RouteReply
    );
    unary!(
        /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
        route_changes, peer_paths::ROUTE_CHANGES, crate::peer::directory::v1::RouteChangesRequest, crate::peer::directory::v1::RouteChangesReply
    );
    unary!(
        /// One page of routes in the selected pool, under Read on the cell.
        route_snapshot, peer_paths::ROUTE_SNAPSHOT, crate::peer::directory::v1::RouteSnapshotRequest, crate::peer::directory::v1::RouteSnapshotReply
    );
    unary!(
        /// The addressed pool's limits and headroom.
        pool_envelope, peer_paths::POOL_ENVELOPE, crate::peer::directory::v1::PoolEnvelopeRequest, crate::peer::directory::v1::PoolEnvelopeReply
    );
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
    unary!(database_status, admin_paths::DATABASE_STATUS, admin::DatabaseStatusRequest, admin::DatabaseStatus);
    unary!(advance_retention_floor, admin_paths::ADVANCE_RETENTION_FLOOR, data::AdvanceRetentionFloorRequest, data::AdvanceRetentionFloorReply);
    unary!(create_database, admin_paths::CREATE_DATABASE, admin::CreateDatabaseRequest, admin::NamedDatabase);
    unary!(delete_database, admin_paths::DELETE_DATABASE, admin::DeleteDatabaseRequest, admin::ErasureProof);
    unary!(fork_database, admin_paths::FORK_DATABASE, admin::ForkDatabaseRequest, admin::NamedDatabase);
    unary!(restore_database, admin_paths::RESTORE_DATABASE, admin::RestoreDatabaseRequest, admin::RestoredDatabase);
    unary!(suspend_database, admin_paths::SUSPEND_DATABASE, admin::SuspendDatabaseRequest, admin::Suspension);
    unary!(resume_database, admin_paths::RESUME_DATABASE, admin::ResumeDatabaseRequest, admin::ResumedDatabase);
}

client!(
    /// The client of `rtdb.admin.v1.RegionAdmin`, on the operator listener of Control.
    RegionAdminClient, CheckedReplyCodec, CheckedReplyCodec::new
);

impl<T> RegionAdminClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(failover_region, region_admin_paths::FAILOVER_REGION, admin::FailoverRegionRequest, admin::FailoverRegionReply);
}

client!(
    /// The operator plane client, authenticated by Control.
    OperatorClient, CheckedReplyCodec, CheckedReplyCodec::new
);

macro_rules! control_clients {
    ($($method:ident $path:ident $rpc:ident($input:ident) -> $output:ident,)*) => {
        $(unary!($method, operator_paths::$path, operator::$input, operator::$output);)*
    };
}

impl<T> OperatorClient<T>
where
    T: GrpcService<tonic::body::Body>,
    T::Error: Into<StdError>,
    T::ResponseBody: Body<Data = Bytes> + Send + 'static,
    <T::ResponseBody as Body>::Error: Into<StdError> + Send,
{
    unary!(retire_pool, operator_paths::RETIRE_POOL, operator::RetirePoolRequest, operator::RetirePoolReply);
    control_methods!(control_clients);

    /// Read or raise a named founder's bound through the authenticated Control service.
    pub async fn founder_bound(&mut self, order: crate::founder::FounderRequest) -> Result<crate::founder::FounderBound, Status> {
        use crate::founder::FounderRequest;
        order.validate()?;
        let reply = match order {
            FounderRequest::ReadStaleWorkBound { founder } =>
                self.read_stale_work_bound(operator::FounderRequest { founder: founder.as_bytes().to_vec() }).await?,
            FounderRequest::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } =>
                self.raise_stale_work_bound(operator::RaiseBoundRequest {
                    founder: founder.as_bytes().to_vec(), expected_revision: expected_revision.get(),
                    bound_micros: bound_micros.get(), retry_key: retry_key.to_vec(),
                }).await?,
        }.into_inner();
        order.decode(reply)
    }

    unary!(move_database, operator_paths::MOVE, operator::MoveRequest, operator::Completed);
    unary!(drain, operator_paths::DRAIN, operator::DrainRequest, operator::Completed);
    unary!(finish_block, operator_paths::FINISH_BLOCK, operator::FinishBlockRequest, operator::FinishBlockReply);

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
        let mut client = RtdbClient::new(service);
        assert_eq!(
            client.changes(futures::stream::iter([crate::v1::ChangesRequest::default()])).await.unwrap_err().code(),
            tonic::Code::Unimplemented,
        );
        client.read(crate::v1::QueryRequest::default()).await.unwrap_err();
        client.transact(crate::v1::TransactRequest::default()).await.unwrap_err();
        client.capabilities(v1::CapabilitiesRequest {}).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            rtdb_paths::CHANGES, rtdb_paths::QUERY, rtdb_paths::TRANSACT,
            rtdb_paths::CAPABILITIES,
        ]);
    }

    #[tokio::test]
    async fn indexed_and_system_queries_share_the_read_stream() {
        let (paths, service) = recording();
        let mut client = RtdbClient::new(service);
        macro_rules! read {
            ($query:ident) => {
                client.read_lookup(tonic::Request::new(data::$query::default())).await.unwrap_err()
            };
        }
        read!(IndexedQuery);
        read!(EraseStatusRequest);
        read!(RetainedFloorRequest);
        assert_eq!(*paths.lock().unwrap(), [rtdb_paths::QUERY; 3]);
    }

    #[tokio::test]
    async fn router_calls_use_the_peer_port() {
        let (paths, service) = recording();
        let mut client = PeerPortClient::new(service);
        client.feed_position(crate::peer::directory::v1::FeedPositionRequest::default()).await.unwrap_err();
        client.pool_watch(crate::peer::directory::v1::PoolWatchRequest::default()).await.unwrap_err();
        client.database_route(crate::peer::directory::v1::RouteRequest::default()).await.unwrap_err();
        client.route_changes(crate::peer::directory::v1::RouteChangesRequest::default()).await.unwrap_err();
        client.route_snapshot(crate::peer::directory::v1::RouteSnapshotRequest::default()).await.unwrap_err();
        client.pool_envelope(crate::peer::directory::v1::PoolEnvelopeRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            peer_paths::FEED_POSITION, peer_paths::POOL_WATCH, peer_paths::ROUTE,
            peer_paths::ROUTE_CHANGES, peer_paths::ROUTE_SNAPSHOT, peer_paths::POOL_ENVELOPE,
        ]);
    }

    #[test]
    fn admin_declares_only_whole_database_operations() {
        let admin = include_str!("../../../proto/rtdb.admin.v1.proto")
            .split_once("service Admin {").unwrap().1.split_once('}').unwrap().0;
        let methods = admin.lines()
            .filter_map(|line| line.trim().strip_prefix("rpc "))
            .map(|rpc| rpc.split_once('(').unwrap().0)
            .collect::<Vec<_>>();
        assert_eq!(methods, [
            "DatabaseStatus", "AdvanceRetentionFloor", "CreateDatabase", "DeleteDatabase", "ForkDatabase",
            "RestoreDatabase", "SuspendDatabase", "ResumeDatabase",
        ]);
    }

    #[tokio::test]
    async fn every_deployment_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = AdminClient::new(service);
        client.database_status(admin::DatabaseStatusRequest::default()).await.unwrap_err();
        client.advance_retention_floor(data::AdvanceRetentionFloorRequest::default()).await.unwrap_err();
        client.create_database(admin::CreateDatabaseRequest::default()).await.unwrap_err();
        client.delete_database(admin::DeleteDatabaseRequest::default()).await.unwrap_err();
        client.fork_database(admin::ForkDatabaseRequest::default()).await.unwrap_err();
        client.restore_database(admin::RestoreDatabaseRequest::default()).await.unwrap_err();
        client.suspend_database(admin::SuspendDatabaseRequest::default()).await.unwrap_err();
        client.resume_database(admin::ResumeDatabaseRequest::default()).await.unwrap_err();
        assert_eq!(*paths.lock().unwrap(), [
            admin_paths::DATABASE_STATUS, admin_paths::ADVANCE_RETENTION_FLOOR, admin_paths::CREATE_DATABASE, admin_paths::DELETE_DATABASE, admin_paths::FORK_DATABASE,
            admin_paths::RESTORE_DATABASE, admin_paths::SUSPEND_DATABASE, admin_paths::RESUME_DATABASE,
        ]);
    }

    #[tokio::test]
    async fn every_operator_rpc_travels_on_its_own_path() {
        let (paths, service) = recording();
        let mut client = OperatorClient::new(service);
        client.retire_pool(operator::RetirePoolRequest::default()).await.unwrap_err();
        macro_rules! exercise {
            ($($method:ident $path:ident $rpc:ident($input:ident) -> $output:ident,)*) => {{
                $(client.$method(operator::$input::default()).await.unwrap_err();)*
                vec![operator_paths::RETIRE_POOL, $(operator_paths::$path,)*]
            }};
        }
        let mut expected = control_methods!(exercise);
        client.move_database(operator::MoveRequest::default()).await.unwrap_err();
        client.drain(operator::DrainRequest::default()).await.unwrap_err();
        client.finish_block(operator::FinishBlockRequest::default()).await.unwrap_err();
        expected.extend([operator_paths::MOVE, operator_paths::DRAIN, operator_paths::FINISH_BLOCK]);
        assert_eq!(*paths.lock().unwrap(), expected);
    }

    #[test]
    fn each_path_names_its_service() {
        for path in [rtdb_paths::QUERY, rtdb_paths::TRANSACT, rtdb_paths::CAPABILITIES] {
            assert!(path.starts_with(&format!("/{}/", rtdb_paths::SERVICE)));
        }
        for path in peer_paths::DIRECTORY {
            assert!(path.starts_with(&format!("/{}/", peer_paths::SERVICE)));
        }
        for path in [operator_paths::RETIRE_POOL, operator_paths::RESOLVE] {
            assert!(path.starts_with(&format!("/{}/", operator_paths::SERVICE)));
        }
        for path in [
            admin_paths::DATABASE_STATUS, admin_paths::ADVANCE_RETENTION_FLOOR, admin_paths::CREATE_DATABASE, admin_paths::DELETE_DATABASE, admin_paths::FORK_DATABASE,
            admin_paths::RESTORE_DATABASE, admin_paths::SUSPEND_DATABASE, admin_paths::RESUME_DATABASE,
        ] {
            assert!(path.starts_with(&format!("/{}/", admin_paths::SERVICE)));
        }
    }
}
