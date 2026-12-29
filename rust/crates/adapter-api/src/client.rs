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

pub use rtdb_wire::{operator_paths, region_admin_paths};
use rtdb_wire::{grpc_client, unary, operator_client::{FounderCall, OperatorOrders}};
use crate::evidence::retired_wire::AdapterFields;

pub type OperatorClient<T> = rtdb_wire::operator_client::OperatorClient<T, AdapterFields>;
pub type RegionAdminClient<T> = rtdb_wire::operator_client::RegionAdminClient<T, AdapterFields>;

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

grpc_client!(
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

grpc_client!(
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

grpc_client!(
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

impl OperatorOrders for AdapterFields {
    type Retirement = operator::RetirePoolReply;
    type Order = crate::founder::FounderRequest;
    type Bound = crate::founder::FounderBound;

    fn founder_call(order: Self::Order) -> Result<FounderCall, Status> {
        use crate::founder::FounderRequest;
        order.validate()?;
        Ok(match order {
            FounderRequest::ReadStaleWorkBound { founder } =>
                FounderCall::Read(operator::FounderRequest { founder: founder.as_bytes().to_vec() }),
            FounderRequest::RaiseStaleWorkBound { founder, expected_revision, bound_micros, retry_key } =>
                FounderCall::Raise(operator::RaiseBoundRequest {
                    founder: founder.as_bytes().to_vec(), expected_revision: expected_revision.get(),
                    bound_micros: bound_micros.get(), retry_key: retry_key.to_vec(),
                }),
        })
    }

    fn founder_bound(order: Self::Order, answer: operator::StaleWorkBound) -> Result<Self::Bound, Status> {
        order.decode(answer)
    }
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
        let expected = rtdb_wire::control_methods!(exercise);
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
