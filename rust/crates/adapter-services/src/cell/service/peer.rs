//! PeerPort directory reads on connections opened by the authenticated RTDB router.

use std::sync::Arc;
use prost::Message;
use rtdb_wire::peer_paths;
use rtdb_auth::Right;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_value::ending::{Stop, WriteState};
use tonic::{Request, Response, Status, body::Body, server::NamedService};

use super::{Observations, run};
use crate::cell::heads::route::BoundHeads;
use rtdb_adapter_server::unary_route;
use crate::protocol::{RefusalEffect, charge, proto, release::UnaryAnswer, requirement::require_known_features, status::{forbidden_status, unsupported_status}};

/// Transport-free directory verb handlers injected into [`PeerDirectory`] by the verb layer.
#[async_trait::async_trait]
pub trait PeerDirectoryVerbs: Send + Sync {
    async fn feed_position(&self, backend: &BoundHeads, request: proto::FeedPositionRequest) -> Result<UnaryAnswer<proto::FeedPositionReply>, Status>;
    async fn pool_watch(&self, backend: &BoundHeads, request: proto::PoolWatchRequest) -> Result<UnaryAnswer<proto::PoolWatchReply>, Status>;
    async fn database_route(&self, backend: &BoundHeads, request: proto::RouteRequest) -> Result<UnaryAnswer<proto::RouteReply>, Status>;
    async fn route_changes(&self, backend: &BoundHeads, request: proto::RouteChangesRequest) -> Result<UnaryAnswer<proto::RouteChangesReply>, Status>;
    async fn route_snapshot(&self, backend: &BoundHeads, request: proto::RouteSnapshotRequest) -> Result<UnaryAnswer<proto::RouteSnapshotReply>, Status>;
    async fn pool_envelope(&self, backend: &BoundHeads, request: proto::PoolEnvelopeRequest) -> Result<proto::PoolEnvelopeReply, Status>;
}

#[derive(Clone)]
pub struct PeerDirectory {
    observations: Observations,
    verbs: Arc<dyn PeerDirectoryVerbs>,
}

impl Observations {
    pub fn peer_directory_with(&self, verbs: Arc<dyn PeerDirectoryVerbs>) -> PeerDirectory {
        PeerDirectory { observations: self.clone(), verbs }
    }
}

impl NamedService for PeerDirectory {
    const NAME: &'static str = peer_paths::SERVICE;
}

impl AdmittedRoutes for PeerDirectory {
    fn route(path: &str) -> Option<Route> {
        peer_paths::DIRECTORY.contains(&path).then_some(Route::Ordinary)
    }

    fn refusal(path: &str, status: Status) -> Status { Observations::refusal(path, status) }
    fn write_state(_: &str) -> WriteState { WriteState::Reads }
    fn stopped(stop: Stop, write: WriteState) -> Status { Observations::stopped(stop, write) }
    fn statement_time(&self, _: &str) -> Option<std::time::Duration> { None }
}

fn require_read(admitted: &Admitted) -> Result<(), Status> {
    if admitted.principal().role_session().is_some_and(|grant| !grant.rights().contains(Right::Read)) {
        return Err(forbidden_status("The capability does not grant read access"));
    }
    Ok(())
}

rtdb_adapter_server::http_service!(PeerDirectory);

impl PeerDirectory {
    fn dispatch(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        if let Err(status) = require_known_features(request.headers()) {
            return Box::pin(async move { Ok(status.into_http()) });
        }
        self.dispatch_pool(request)
    }

    fn dispatch_pool(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            peer_paths::FEED_POSITION => unary_route!(service, request, feed_position, proto::FeedPositionRequest, proto::FeedPositionReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::POOL_WATCH => unary_route!(service, request, pool_watch, proto::PoolWatchRequest, proto::PoolWatchReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::POOL_ENVELOPE => unary_route!(service, request, pool_envelope, proto::PoolEnvelopeRequest, proto::PoolEnvelopeReply, crate::protocol::decode::data::checked_codec()),
            _ => self.dispatch_routes(request),
        }
    }

    fn dispatch_routes(&self, request: http::Request<Body>) -> rtdb_adapter_server::dispatch::HttpReply {
        let service = self.clone();
        match request.uri().path() {
            peer_paths::ROUTE => unary_route!(service, request, database_route, proto::RouteRequest, proto::RouteReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::ROUTE_CHANGES => unary_route!(service, request, route_changes, proto::RouteChangesRequest, proto::RouteChangesReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::ROUTE_SNAPSHOT => unary_route!(service, request, route_snapshot, proto::RouteSnapshotRequest, proto::RouteSnapshotReply, crate::protocol::decode::data::checked_codec()),
            _ => Box::pin(async { Ok(unsupported_status("peer.directory", "Unknown peer directory method").into_http()) }),
        }
    }

    /// The pool feed's current position over the requested intervals.
    async fn feed_position(&self, request: Request<proto::FeedPositionRequest>) -> Result<Response<proto::FeedPositionReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, body.writer_epoch)?;
        self.observations.response(run(&admitted, self.verbs.feed_position(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One poll of the pool feed.
    async fn pool_watch(&self, request: Request<proto::PoolWatchRequest>) -> Result<Response<proto::PoolWatchReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, body.writer_epoch)?;
        self.observations.response(run(&admitted, self.verbs.pool_watch(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// Where one database lives: its pool and route generation, from the cell's route register.
    async fn database_route(&self, request: Request<proto::RouteRequest>) -> Result<Response<proto::RouteReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, None)?;
        self.observations.response(run(&admitted, self.verbs.database_route(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
    async fn route_changes(&self, request: Request<proto::RouteChangesRequest>) -> Result<Response<proto::RouteChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, None)?;
        self.observations.response(run(&admitted, self.verbs.route_changes(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of routes in the selected pool, under Read on the cell.
    async fn route_snapshot(&self, request: Request<proto::RouteSnapshotRequest>) -> Result<Response<proto::RouteSnapshotReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, None)?;
        self.observations.response(run(&admitted, self.verbs.route_snapshot(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// The serving pool's limits and headroom, under any capability of the cell; bound to no writer epoch.
    async fn pool_envelope(&self, request: Request<proto::PoolEnvelopeRequest>) -> Result<Response<proto::PoolEnvelopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.observations.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, self.verbs.pool_envelope(&backend, body), RefusalEffect::NotApplied).await??))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    struct StubVerbs;

    #[async_trait::async_trait]
    impl PeerDirectoryVerbs for StubVerbs {
        async fn feed_position(&self, _: &BoundHeads, _: proto::FeedPositionRequest) -> Result<UnaryAnswer<proto::FeedPositionReply>, Status> { Err(Status::internal("stub")) }
        async fn pool_watch(&self, _: &BoundHeads, _: proto::PoolWatchRequest) -> Result<UnaryAnswer<proto::PoolWatchReply>, Status> { Err(Status::internal("stub")) }
        async fn database_route(&self, _: &BoundHeads, _: proto::RouteRequest) -> Result<UnaryAnswer<proto::RouteReply>, Status> { Err(Status::internal("stub")) }
        async fn route_changes(&self, _: &BoundHeads, _: proto::RouteChangesRequest) -> Result<UnaryAnswer<proto::RouteChangesReply>, Status> { Err(Status::internal("stub")) }
        async fn route_snapshot(&self, _: &BoundHeads, _: proto::RouteSnapshotRequest) -> Result<UnaryAnswer<proto::RouteSnapshotReply>, Status> { Err(Status::internal("stub")) }
        async fn pool_envelope(&self, _: &BoundHeads, _: proto::PoolEnvelopeRequest) -> Result<proto::PoolEnvelopeReply, Status> { Err(Status::internal("stub")) }
    }

    #[tokio::test]
    async fn every_directory_path_has_a_private_handler_and_mark_stays_on_its_own_session() {
        let directory = Observations::new(Default::default()).peer_directory_with(Arc::new(StubVerbs));
        for path in peer_paths::DIRECTORY {
            assert!(rtdb_wire::pool_relay::ingress_only_path(path));
            assert_eq!(PeerDirectory::route(path), Some(Route::Ordinary));
            let response = directory.dispatch(http::Request::post(path).body(Body::empty()).unwrap()).await.unwrap();
            assert_ne!(Status::from_header_map(response.headers()).unwrap().code(), tonic::Code::Unimplemented);
        }
        assert_eq!(PeerDirectory::route(rtdb_wire::idle_owner::IDLE_OWNER_TIME_PATH), None);
    }
}
