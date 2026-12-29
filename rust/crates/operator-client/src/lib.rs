//! Operator requests, replies and the authenticated channel to Control.
#![allow(unexpected_cfgs)]
#![cfg_attr(verus_keep_ghost, feature(proc_macro_hygiene))]
#![forbid(unsafe_code)]
#![cfg_attr(not(test), deny(clippy::disallowed_types, clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing, clippy::panic, clippy::unreachable, clippy::todo, clippy::unimplemented))]

use std::{sync::Arc, time::Duration};

use bijection_effects::WallClock;
use rtdb_adapter_api::{operator::v1 as proto, OperatorClient};
use rtdb_cell_registers::admin::{Reply, Request};
use rtdb_identity::OperatorIdentity;
use rtdb_net::{NetStream, Network};
use tonic::{Response, Status};

pub mod commands;
pub mod errors;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod connection_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod maintenance_step;
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
pub mod operator_step;

pub struct OperatorDialer {
    network: Arc<dyn Network>,
    identity: OperatorIdentity,
    wall: Arc<dyn WallClock>,
    within: Duration,
}

impl OperatorDialer {
    pub fn new(network: Arc<dyn Network>, identity: OperatorIdentity, within: Duration, wall: Arc<dyn WallClock>) -> Self {
        Self { network, identity, within, wall }
    }

    async fn connect(&self, control: &str) -> rtdb_value::error::Result<NetStream> {
        self.identity.connect(self.network.as_ref(), self.wall.clone(), control, self.within).await
    }

    async fn client(&self, addr: &str) -> rtdb_value::error::Result<OperatorClient<tonic::transport::Channel>> {
        Ok(OperatorClient::new(connect_operator(self, addr).await?))
    }

    pub async fn execute_operator(&self, addr: &str, request: Request) -> rtdb_value::error::Result<Reply> {
        commands::send(&mut self.client(addr).await?, request).await.map_err(refusal)
    }

    pub async fn move_database(
        &self, addr: &str, pool: &str, node: &str, database: rtdb_storage_encoding::coord::DatabaseId, to: Option<String>,
    ) -> rtdb_value::error::Result<()> {
        let reply = self.client(addr).await?.move_database(proto::MoveRequest {
            target: Some(proto::NodeTarget { pool: pool.into(), node: node.into() }), database_id: database.0.to_vec(), to,
        }).await;
        connection_step::acknowledge(reply).map_err(refusal)
    }

    pub async fn drain(&self, addr: &str, pool: &str, node: &str) -> rtdb_value::error::Result<()> {
        let reply = self.client(addr).await?.drain(proto::DrainRequest {
            target: Some(proto::NodeTarget { pool: pool.into(), node: node.into() }),
        }).await;
        connection_step::acknowledge(reply).map_err(refusal)
    }

    /// Gives the Control at `addr` an order about a lost region ([`rtdb_adapter_api::RegionAdminClient`]).
    pub async fn failover_region(
        &self, addr: &str, request: rtdb_adapter_api::admin_v1::FailoverRegionRequest,
    ) -> rtdb_value::error::Result<rtdb_adapter_api::admin_v1::FailoverRegionReply> {
        let mut client = rtdb_adapter_api::RegionAdminClient::new(connect_operator(self, addr).await?);
        client.failover_region(request).await.map(Response::into_inner).map_err(refusal)
    }
}

pub async fn connect_operator(
    dialer: &OperatorDialer, control: &str,
) -> rtdb_value::error::Result<tonic::transport::Channel> {
    channel(dialer.connect(control).await?).await
}

pub fn transport_error(error: impl std::fmt::Display) -> rtdb_value::error::Anomaly {
    rtdb_value::error::Anomaly::from_code(errors::ROOT_ADMIN, error.to_string())
}

pub async fn channel(stream: NetStream) -> rtdb_value::error::Result<tonic::transport::Channel> {
    rtdb_grpc_transport::client::channel(tonic::transport::Endpoint::from_static("http://control.rtdb"), stream)
        .await
        .map_err(transport_error)
}

fn refusal(status: Status) -> rtdb_value::error::Anomaly {
    let plain = rtdb_value::error::Anomaly::from_code(errors::ROOT_ADMIN, status.message().to_owned());
    connection_step::worded(rtdb_wire::grpc::decode_status_anomaly(&status), plain)
}
