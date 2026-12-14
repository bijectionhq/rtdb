//! Requests an idle Beacon from the pool member writing the observed Home.

use std::{io, sync::Arc, time::Duration};

use rtdb_value::{
    coord::{DatabaseId, Version},
    error::{Anomaly, Code, ForbiddenKind, Kind, Result, UnavailableKind, UnsupportedKind},
};
use rtdb_wire::{error_codec::decode_anomaly, idle_owner::{IDLE_OWNER_TIME_PATH, v1::{MarkReply, MarkRequest}}};
use tonic::{Request, Status, transport::{Channel, Endpoint}};
use tonic_prost::ProstCodec;

use super::IdleBeacon;
use crate::{membership::HomeWriter, peer::{Dialer, idle_owner::MAX_MESSAGE_BYTES}, pool_reads::HomeRoute};

const HOME_ATTEMPTS: usize = 5;
const HOME_UNREACHABLE: Code = Code::new("rtdb.shard/home-unreachable", Kind::Unavailable(UnavailableKind::PeerIo));
const FORBIDDEN: Code = Code::new("rtdb.shard-api/forbidden", Kind::Forbidden(ForbiddenKind::PermissionDenied));
const UNKNOWN_CALL: Code = Code::new("rtdb.shard-api/unknown-call", Kind::Unsupported(UnsupportedKind::Unsupported));

/// The base owner-time client. A reconnect resolves the Home route again.
pub struct RemoteIdleBeacon {
    route: Arc<HomeRoute>,
    dialer: Dialer,
}

impl RemoteIdleBeacon {
    pub fn new(route: Arc<HomeRoute>, dialer: Dialer) -> Self { Self { route, dialer } }

    fn channel(&self, database: DatabaseId) -> Channel {
        let route = Arc::clone(&self.route);
        let dialer = self.dialer.clone();
        let connector = tower::service_fn(move |_: http::Uri| {
            let route = Arc::clone(&route);
            let dialer = dialer.clone();
            async move {
                let HomeWriter::Live(member) = route.peer_of(database).await.map_err(|error| io::Error::other(error.to_string()))? else {
                    return Err(io::Error::other("No node advertises the home of the database"));
                };
                dialer.open_idle_owner(&member, database).await
                    .map(hyper_util::rt::TokioIo::new).map_err(io::Error::other)
            }
        });
        Endpoint::from_static("http://home.shard.rtdb").connect_with_connector_lazy(connector)
    }
}

#[async_trait::async_trait]
impl IdleBeacon for RemoteIdleBeacon {
    async fn request(&self, database: DatabaseId, through: Version) -> Result<Version> {
        let channel = self.channel(database);
        let mut tried = 1;
        loop {
            match idle_owner_time(channel.clone(), through).await {
                Err(error) if matches!(error.kind, Kind::Unavailable(UnavailableKind::PeerIo)) && tried < HOME_ATTEMPTS => {
                    tried += 1;
                    tokio::time::sleep(Duration::from_millis(10u64 << tried.min(6))).await;
                }
                answer => return answer,
            }
        }
    }
}

async fn idle_owner_time(channel: Channel, through: Version) -> Result<Version> {
    let mut grpc = tonic::client::Grpc::new(channel)
        .max_decoding_message_size(MAX_MESSAGE_BYTES)
        .max_encoding_message_size(MAX_MESSAGE_BYTES);
    grpc.ready().await.map_err(|error| {
        Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer connection is not ready: {error}"))
    })?;
    let request = MarkRequest { through: through.0, principal: None };
    let reply: MarkReply = grpc.unary(Request::new(request), http::uri::PathAndQuery::from_static(IDLE_OWNER_TIME_PATH), ProstCodec::default())
        .await.map_err(call_error)?.into_inner();
    match reply.error {
        Some(error) => Err(decode_anomaly(&error)),
        None => Ok(Version(reply.w)),
    }
}

fn call_error(status: Status) -> Anomaly {
    match status.code() {
        tonic::Code::PermissionDenied => Anomaly::from_code(FORBIDDEN, status.message().to_owned()),
        tonic::Code::Unimplemented => Anomaly::from_code(UNKNOWN_CALL, status.message().to_owned()),
        _ => Anomaly::from_code(HOME_UNREACHABLE, format!("A shard peer call was lost: {status}")),
    }
}
