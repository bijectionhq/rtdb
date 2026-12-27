//! PeerPort directory reads on connections opened by the authenticated RTDB router.

use prost::Message;
use rtdb_wire::peer_paths;
use rtdb_auth::Right;
use rtdb_grpc::admission::{Admitted, AdmittedRoutes, Route};
use rtdb_value::ending::{Stop, WriteState};
use tonic::{Request, Response, Status, body::Body, server::NamedService};

use super::{CellService, run};
use rtdb_adapter_server::unary_route;
use crate::protocol::{RefusalEffect, charge, proto, requirement::require_known_features, status::{forbidden_status, unsupported_status}};
use crate::verbs;

#[derive(Clone)]
pub struct PeerDirectory(CellService);

impl CellService {
    pub fn peer_directory(&self) -> PeerDirectory { PeerDirectory(self.clone()) }
}

impl NamedService for PeerDirectory {
    const NAME: &'static str = peer_paths::SERVICE;
}

impl AdmittedRoutes for PeerDirectory {
    fn route(path: &str) -> Option<Route> {
        peer_paths::DIRECTORY.contains(&path).then_some(Route::Ordinary)
    }

    fn refusal(path: &str, status: Status) -> Status { CellService::refusal(path, status) }
    fn write_state(_: &str) -> WriteState { WriteState::Reads }
    fn stopped(stop: Stop, write: WriteState) -> Status { CellService::stopped(stop, write) }
    fn statement_time(&self, _: &str) -> Option<std::time::Duration> { None }
}

fn require_read(admitted: &Admitted) -> Result<(), Status> {
    if admitted.principal().capability().is_some_and(|grant| !grant.rights().contains(Right::Read)) {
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
        let service = self.clone();
        match request.uri().path() {
            peer_paths::FEED_POSITION => unary_route!(service, request, feed_position, proto::FeedPositionRequest, proto::FeedPositionReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::POOL_WATCH => unary_route!(service, request, pool_watch, proto::PoolWatchRequest, proto::PoolWatchReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::ROUTE => unary_route!(service, request, database_route, proto::RouteRequest, proto::RouteReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::ROUTE_CHANGES => unary_route!(service, request, route_changes, proto::RouteChangesRequest, proto::RouteChangesReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::ROUTE_SNAPSHOT => unary_route!(service, request, route_snapshot, proto::RouteSnapshotRequest, proto::RouteSnapshotReply, crate::protocol::decode::data::checked_codec()),
            peer_paths::POOL_ENVELOPE => unary_route!(service, request, pool_envelope, proto::PoolEnvelopeRequest, proto::PoolEnvelopeReply, crate::protocol::decode::data::checked_codec()),
            _ => Box::pin(async { Ok(unsupported_status("peer.directory", "Unknown peer directory method").into_http()) }),
        }
    }

    /// The pool feed's current position over the requested intervals.
    async fn feed_position(&self, request: Request<proto::FeedPositionRequest>) -> Result<Response<proto::FeedPositionReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, body.writer_epoch)?;
        self.0.released(run(&admitted, verbs::feed_position(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One poll of the pool feed.
    async fn pool_watch(&self, request: Request<proto::PoolWatchRequest>) -> Result<Response<proto::PoolWatchReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, body.writer_epoch)?;
        self.0.released(run(&admitted, verbs::pool_watch(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// Where one database lives: its pool and route generation, from the cell's route register.
    async fn database_route(&self, request: Request<proto::RouteRequest>) -> Result<Response<proto::RouteReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, None)?;
        self.0.released(run(&admitted, verbs::database_route(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One pool's route changes after an exclusive pool-local cursor, under Read on the cell.
    async fn route_changes(&self, request: Request<proto::RouteChangesRequest>) -> Result<Response<proto::RouteChangesReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, None)?;
        self.0.released(run(&admitted, verbs::route_changes(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// One page of routes in the selected pool, under Read on the cell.
    async fn route_snapshot(&self, request: Request<proto::RouteSnapshotRequest>) -> Result<Response<proto::RouteSnapshotReply>, Status> {
        let admitted = Admitted::of(&request)?;
        require_read(&admitted)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, None)?;
        self.0.released(run(&admitted, verbs::route_snapshot(&backend, body), RefusalEffect::NotApplied).await??)
    }

    /// The serving pool's limits and headroom, under any capability of the cell; bound to no writer epoch.
    async fn pool_envelope(&self, request: Request<proto::PoolEnvelopeRequest>) -> Result<Response<proto::PoolEnvelopeReply>, Status> {
        let admitted = Admitted::of(&request)?;
        let body = request.into_inner();
        let _charged = charge(admitted.memory(), body.encoded_len(), 32)?;
        let backend = self.0.directory(&admitted, None)?;
        Ok(Response::new(run(&admitted, verbs::pool_envelope(&backend, body), RefusalEffect::NotApplied).await??))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn every_directory_path_has_a_private_handler_and_mark_stays_on_its_own_session() {
        let directory = CellService::new(Default::default(), None, rtdb_effects::system::monotonic(), rtdb_effects::system::wall()).peer_directory();
        for path in peer_paths::DIRECTORY {
            assert!(rtdb_wire::pool_relay::ingress_only_path(path));
            assert_eq!(PeerDirectory::route(path), Some(Route::Ordinary));
            let response = directory.dispatch(http::Request::post(path).body(Body::empty()).unwrap()).await.unwrap();
            assert_ne!(Status::from_header_map(response.headers()).unwrap().code(), tonic::Code::Unimplemented);
        }
        assert_eq!(PeerDirectory::route(rtdb_wire::idle_owner::IDLE_OWNER_TIME_PATH), None);
    }
}
