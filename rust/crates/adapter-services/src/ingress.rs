//! The cell ingress: one cell-wide client HTTP/2 session, with a pool selected and authorized for each RPC and the
//! call forwarded to a serving node of that pool.

use std::{convert::Infallible, net::SocketAddr, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::SystemTime};

use futures::future::BoxFuture;
use hyper::{body::Incoming, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use rtdb_adapter_api::{admin_paths, status::invalid_request_status};
use rtdb_cell_ingress::pool_connections::{PoolConnection, PoolConnections};
use rtdb_cell_records::routing::{CellRouter, IngressDialer};
use rtdb_identity::network_caps::RelaySession;
use crate::data::service::{MAX_MESSAGE_BYTES, check_relay, deadline_exceeded_status, feed_codec::{Delivery, peer_changes}, forwarded_commands, relayed_feed};
use bijection_effects::RelayAnchor;
use rtdb_effects::Effects;
use rtdb_grpc::origin::{DELEGATION_HEADER, ROUTED_CLIENT_HEADER, set_routed_client};
use rtdb_identity::ingress::{ClientPoolTrust, IngressClient, unauthorized_pool};
use rtdb_net::NetStream;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::PoolName};
use rtdb_wire::whole_stream::whole_request;
use rtdb_wire::{pool_relay::ingress_only_path, rtdb_paths};
use rtdb_wire::grpc::{DATABASE_HEADER, database::{DATABASE_TARGET_HEADER, take_database_target}};
use tonic::{Status, body::Body, codegen::Service, metadata::MetadataMap, transport::{Channel, Endpoint}};
use tower::ServiceExt;

use crate::protocol::{Verb, ingress_step::{self, Destination, KeyClaim, Loss}, status::{
    RefusalEffect, forbidden_status, has_terminal_status, status_from_anomaly, status_from_external,
    told_of, unavailable_status, unknown_transport_status, unappended_write_status, unsettled_write_status, write_of,
}};

#[path = "ingress_call_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ingress_call_step;

const MAX_STREAMS_PER_CLIENT: u32 = 128;

/// A passive RPC router. Backend channels are shared by all clients of this ingress.
pub struct RoutedIngress {
    pools: PoolConnections<Channel, RelaySession>,
    clients: Arc<ClientPoolTrust>,
    effects: Effects,
}

type PoolChannel = PoolConnection<Channel, RelaySession>;

/// A call whose client may use its pool, with what the ingress decided of its route.
struct RoutedCall {
    request: http::Request<Body>,
    hint: Arc<str>,
    /// Set before the pool can receive any of the call.
    sent: Arc<AtomicBool>,
    pool: PoolName,
    route: ingress_step::Forward,
    /// Whether the answer needs the witness of a keeper.
    bounded: bool,
    /// Whether the caller sees that witness.
    report_deadline: bool,
}

impl RoutedIngress {
    /// Routes over `router`'s pool members, dialled through `dialer`, for the clients `clients` admits; each call tries
    /// at most `candidates` members of its pool.
    pub fn new(
        router: Arc<dyn CellRouter>, dialer: impl IngressDialer<Stream = NetStream, Peer = RelaySession> + 'static, clients: ClientPoolTrust, effects: Effects, candidates: usize,
    ) -> Arc<Self> {
        let pools = PoolConnections::new(router, Arc::new(dialer), Arc::clone(effects.monotonic()), candidates, |stream| Box::pin(open_channel(stream)));
        Arc::new(Self { pools, clients: Arc::new(clients), effects })
    }

    /// Backend channels spawn transport tasks on the worker that first dials them.
    pub fn for_worker(&self) -> Arc<Self> {
        Arc::new(Self { pools: self.pools.for_worker(), clients: self.clients.clone(), effects: self.effects.clone() })
    }

    /// Serves one HTTP/2 session terminated by the cell's client listener.
    pub async fn serve(self: Arc<Self>, stream: NetStream) -> Result<()> {
        let (stream, client) = stream.admit_peer_lifetime(self.effects.wall().clone(), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| {
                Anomaly::from_code(rtdb_domain::errors::INVALID_CERTIFICATE, "Client certificate required by cell ingress")
            })?;
            let client = self.clients.client(chain, now)?;
            let not_after = client.not_after();
            Ok((Arc::new(client), not_after))
        })?;
        let remote = stream.peer_addr().as_tcp();
        let hint: Arc<str> = format!("{}:{}", stream.server_name().unwrap_or_default(), stream.peer_addr()).into();
        let socket = TokioIo::new(stream);
        let connection = rtdb_grpc::egress::AnswerConnection::default();
        let ended = connection.ended().clone();
        let service = service_fn(move |request: http::Request<Incoming>| -> BoxFuture<'static, std::result::Result<http::Response<Body>, Infallible>> {
            let (ingress, client, hint) = (self.clone(), client.clone(), hint.clone());
            let (connection, clock) = (connection.clone(), Arc::clone(self.effects.monotonic()));
            Box::pin(async move {
                let request = whole_request(request.map(Body::new));
                let verb = Verb::from_path(request.uri().path());
                let sent = Arc::new(AtomicBool::new(false));
                let response = ingress.forward(request, client, hint, remote, Arc::clone(&sent)).await;
                let response = response.unwrap_or_else(|status| {
                    rtdb_grpc::status::map_status(ingress_refusal(verb, status, sent.load(Ordering::SeqCst))).into_http()
                });
                Ok(rtdb_grpc::egress::watch_response(response, connection, clock))
            })
        });
        let serving = http2::Builder::new(TokioExecutor::new()).max_concurrent_streams(MAX_STREAMS_PER_CLIENT)
            .max_header_list_size(rtdb_auth::MAX_REQUEST_HEADER_LIST_BYTES).serve_connection(socket, service);
        // Dropping the connection drops every frame still queued on it.
        let result = tokio::select! {
            biased;
            () = ended.cancelled_owned() => Ok(()),
            result = serving => result,
        };
        result
            .map_err(|error| Anomaly::from_code(rtdb_cell_ingress::errors::INGRESS_IO, error.to_string()))
    }

    fn forward(
        self: Arc<Self>, mut request: http::Request<Body>, client: Arc<IngressClient>, hint: Arc<str>,
        remote: Option<SocketAddr>, sent: Arc<AtomicBool>,
    ) -> BoxFuture<'static, std::result::Result<http::Response<Body>, Status>> {
        Box::pin(async move {
            if rtdb_buggify::buggify!("adapter_server.ingress.yield_before_forward", 100_000) {
                rtdb_effects::yield_now().await;
            }
            refuse_private_exchange(request.uri().path())?;
            let pool = route_database(self.pools.router(), &mut request, &client, &hint).await?;
            let now = self.effects.wall().now().to_system_time().ok_or_else(|| unavailable_status("The cell clock is outside the certificate time range", RefusalEffect::NotApplied))?;
            admit_route(&mut request, &pool, &client, now, remote)?;
            let bounded = Verb::from_path(request.uri().path()).is_some_and(ingress_step::needs_witness);
            let route = ingress_step::forward(request.uri().path() == rtdb_paths::CHANGES);
            let delegation = rtdb_grpc::origin::parse_delegation(request.headers())?;
            let report_deadline = delegation == Some(rtdb_grpc::origin::DelegationMode::Forward);
            request.headers_mut().remove(crate::data::service::SYSTEM_RESULT);
            request.headers_mut().insert(DELEGATION_HEADER, http::HeaderValue::from_static("forward"));
            self.forward_routed(RoutedCall {
                request, hint, sent, pool, route, bounded, report_deadline,
            }).await
        })
    }

    fn forward_routed(
        self: Arc<Self>, call: RoutedCall,
    ) -> BoxFuture<'static, std::result::Result<http::Response<Body>, Status>> {
        use ingress_step::Forward;
        Box::pin(async move {
            let RoutedCall {
                request, hint, sent, pool, route, bounded, report_deadline,
            } = call;
            let mut channel = match route {
                Forward::Changes => {
                    let channel = Arc::clone(&self).channel(pool, hint).await?;
                    return Ok(self.forward_changes(request, channel).await);
                }
                Forward::Direct => Arc::clone(&self).channel(pool, hint).await?,
            };
            let after_handoff = forwarded_effect(request.uri().path());
            let anchor = RelayAnchor::sample(self.effects.monotonic());
            let mut response = Self::send(&mut channel.channel, request, after_handoff, &sent).await?;
            let operational = response.headers_mut().remove(crate::data::service::SYSTEM_RESULT)
                .map(|kind| kind == "operational");
            self.admit_answer(&mut response, ingress_step::bounded_answer(bounded, operational), &channel.peer, &anchor, after_handoff)?;
            if !report_deadline {
                response.headers_mut().remove(DELEGATION_HEADER);
            }
            Ok(response)
        })
    }

    /// Sets `sent` before the pool can receive any of the call.
    fn send<'a>(
        channel: &'a mut Channel, request: http::Request<Body>, after_handoff: RefusalEffect, sent: &'a AtomicBool,
    ) -> BoxFuture<'a, std::result::Result<http::Response<Body>, Status>> {
        Box::pin(async move {
            let ready = channel.ready().await.map_err(|_| {
                unavailable_status("The serving connection is unavailable", RefusalEffect::NotApplied)
            })?;
            sent.store(true, Ordering::SeqCst);
            ready.call(request).await.map_err(|error| lost_call(&error, after_handoff))
        })
    }

    async fn forward_changes(
        &self, request: http::Request<Body>, upstream: PoolChannel,
    ) -> http::Response<Body> {
        use crate::protocol::{decode::data::checked_codec, proto};
        use futures::StreamExt as _;
        let monotonic = Arc::clone(self.effects.monotonic());
        let call = move |request: tonic::Request<tonic::Streaming<rtdb_adapter_api::v1::ChangesRequest>>| async move {
            let (metadata, _, commands) = request.into_parts();
            let (forwarded, mut failed) = forwarded_commands(commands);
            let request = tonic::Request::from_parts(metadata, Default::default(), forwarded);
            let anchor = RelayAnchor::sample(&monotonic);
            let response = peer_changes(upstream.channel, request).await.map_err(|error| lost_open(error))?;
            let (mut metadata, mut replies, extensions) = response.into_parts();
            metadata.remove(DELEGATION_HEADER);
            let stream = async_stream::try_stream! {
                while let Some(reply) = replies.message().await? {
                    yield reply;
                }
                ingress_call_step::feed_end(failed.try_recv())?;
            };
            let released = relayed_feed(Box::pin(stream), upstream.peer, anchor, monotonic, false)
                .map(move |reply| reply.and_then(Delivery::public));
            Ok::<_, Status>(tonic::Response::from_parts(metadata, released, extensions))
        };
        rtdb_adapter_server::dispatch::grpc(checked_codec(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))
            .streaming(rtdb_adapter_server::dispatch::Handler::new(call), request).await
    }

    fn admit_answer(
        &self, response: &mut http::Response<Body>, bounded: bool, peer: &RelaySession,
        anchor: &RelayAnchor, after_handoff: RefusalEffect,
    ) -> std::result::Result<(), Status> {
        let refused = || unknown_transport_status("The answer lacks a usable keeper witness", after_handoff);
        use ingress_step::Answer;
        let value = match relay_answer(response.headers(), bounded) {
            Answer::Refuse => return Err(refused()),
            Answer::Plain => return Ok(()),
            Answer::StatusOnly => {
                *response.body_mut() = Body::empty();
                return Ok(());
            }
            Answer::Check(value) => value,
        };
        let header = value.to_str().map_err(|_| refused())?;
        let witness = rtdb_database::delivery::parse_relay_witness_header(header).ok_or_else(refused)?;
        let witness = check_relay(peer, witness, anchor, self.effects.monotonic()).ok_or_else(refused)?;
        let value = rtdb_database::delivery::relay_witness_header(&witness).parse().map_err(|_| refused())?;
        response.headers_mut().insert(DELEGATION_HEADER, value);
        Ok(())
    }

    fn channel(self: Arc<Self>, pool: PoolName, hint: Arc<str>) -> BoxFuture<'static, std::result::Result<PoolChannel, Status>> {
        Box::pin(async move {
            self.pools.connect(pool, hint, false).await.map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))
        })
    }
}

async fn open_channel(stream: NetStream) -> Result<Channel> {
    rtdb_grpc::client::channel(Endpoint::from_static("http://rtdb-pool"), stream).await
        .map_err(|error| Anomaly::from_code(rtdb_cell_ingress::errors::INGRESS_IO, error.to_string()))
}

fn forwarded_effect(path: &str) -> RefusalEffect {
    told_of(write_of(path))
}

/// Whether the backend channel ended its wait at the forwarded `grpc-timeout`. That is often before the pool's own answer
/// to the same deadline arrives.
fn passed_deadline(error: &(dyn std::error::Error + 'static)) -> bool {
    std::iter::successors(Some(error), |error| error.source()).any(|error| error.is::<tonic::TimeoutExpired>())
}

/// The answer to an open of a change feed that the pool refused or did not answer.
fn lost_open(error: Status) -> Status {
    if passed_deadline(&error) { deadline_exceeded_status(RefusalEffect::NotApplied) } else { error }
}

/// The answer to a call that the pool did not answer.
fn lost_call(error: &(dyn std::error::Error + 'static), effect: RefusalEffect) -> Status {
    match ingress_step::loss(passed_deadline(error), effect, ()) {
        Loss::Deadline(effect) => deadline_exceeded_status(effect),
        Loss::Channel(effect, ()) => unknown_transport_status("The routed RPC lost its connection", effect),
    }
}

/// The ingress's own refusal of a call, which it had `sent` on or not.
fn ingress_refusal(verb: Option<Verb>, status: Status, sent: bool) -> Status {
    match ingress_step::key_claim(verb.is_some_and(Verb::is_repeatable), sent) {
        KeyClaim::Unkeyed => status,
        KeyClaim::Unsettled => unsettled_write_status(status),
        KeyClaim::Unappended => unappended_write_status(status),
    }
}

fn relay_answer(headers: &http::HeaderMap, bounded: bool) -> ingress_step::Answer<&http::HeaderValue> {
    let mut values = headers.get_all(DELEGATION_HEADER).iter();
    ingress_step::answer(values.next(), values.next().is_some(), bounded, has_terminal_status(headers))
}

fn client_headers(headers: &http::HeaderMap) -> bool {
    headers.keys().all(|header| {
        let name = header.as_str();
        ingress_step::client_header(
            name == ROUTED_CLIENT_HEADER, name.starts_with("x-rtdb-"), name.ends_with("-target-bin"), name == DATABASE_TARGET_HEADER,
        )
    })
}

fn route_target<B>(request: &mut http::Request<B>) -> std::result::Result<Option<rtdb_wire::grpc::database::DatabaseTarget>, Status> {
    let invalid = || invalid_request_status("Invalid database selector for this RPC");
    if !client_headers(request.headers()) { return Err(invalid()); }
    let mut metadata = MetadataMap::from_headers(std::mem::take(request.headers_mut()));
    let target = take_database_target(&mut metadata).map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
    *request.headers_mut() = metadata.into_headers();
    Ok(target)
}

/// Resolve once per RPC, before opening a channel. No routing decision comes back through client metadata.
async fn route_database<B>(
    router: &dyn CellRouter, request: &mut http::Request<B>, client: &IngressClient, hint: &str,
) -> std::result::Result<PoolName, Status> {
    let path = request.uri().path();
    let create = path == admin_paths::CREATE_DATABASE;
    let capabilities = path == rtdb_paths::CAPABILITIES;
    let invalid = || invalid_request_status("Invalid database selector for this RPC");
    let target = route_target(request)?;
    let mut names = request.headers().get_all(DATABASE_HEADER).iter();
    let name = ingress_step::database_name(names.next(), names.next().is_some()).map_err(|()| invalid())?;
    let home = match ingress_step::destination(create, capabilities, target, name) {
        Destination::Id(target) => router.home(target.database, target.told).await,
        Destination::Name(name) => router.home_by_name(name.to_str().map_err(|_| invalid())?).await,
        // A new database has no route yet. Control chooses its placement from the order in the body.
        Destination::Cell => return serving_pool(router, client, hint),
        Destination::Refuse => return Err(invalid()),
    };
    home.and_then(|pool| pool.ok_or_else(unauthorized_pool))
        .map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))
}

fn serving_pool(router: &dyn CellRouter, client: &IngressClient, hint: &str) -> std::result::Result<PoolName, Status> {
    client.granted_pools().find(|pool| {
        router.candidates(pool.as_str(), hint, 1).first().is_some_and(|node| node.writer_key.is_some())
    }).cloned().ok_or_else(|| unavailable_status("No serving node is available", RefusalEffect::NotApplied))
}

/// Only RTDB processes may ask for the peer directory.
fn refuse_private_exchange(path: &str) -> std::result::Result<(), Status> {
    if ingress_only_path(path) {
        return Err(forbidden_status("Only the RTDB router may read the peer directory"));
    }
    Ok(())
}

/// Check the live certificate after the asynchronous directory lookup, then bind the private relay to that home.
fn admit_route<B>(
    request: &mut http::Request<B>, pool: &PoolName, client: &IngressClient, now: SystemTime, remote: Option<SocketAddr>,
) -> std::result::Result<(), Status> {
    let key = client.authorize(pool, now).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
    set_routed_client(request.headers_mut(), pool, pool, key, remote);
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use parking_lot::Mutex;
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use rtdb_domain::names::CellName;
    use rtdb_wire::{rtdb_paths::QUERY as DATA_READ, grpc::database::{DatabaseTarget, target_database}};
    use rtdb_cell_records::routing::Candidate;
    use rtdb_storage_encoding::coord::DatabaseId;
    use std::{collections::BTreeMap, time::{Duration, UNIX_EPOCH}};

    #[test]
    fn a_lost_forwarded_exchange_keeps_its_transport_code_and_typed_effect() {
        use rtdb_adapter_api::v1::tables::{Reason, refusal::Effect};

        for (path, expected) in [
            (DATA_READ, Effect::NotApplied),
            (admin_paths::DATABASE_STATUS, Effect::NotApplied),
            (rtdb_paths::TRANSACT, Effect::MayHaveApplied),
            (admin_paths::CREATE_DATABASE, Effect::MayHaveApplied),
        ] {
            let status = unknown_transport_status("lost exchange", forwarded_effect(path));
            assert_eq!(status.code(), tonic::Code::Unknown);
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect, expected as i32);
            assert!(matches!(refusal.reason(), Some(Reason::Unavailable(_))));
        }
    }

    #[test]
    fn a_forwarded_call_that_reaches_its_deadline_says_so_and_keeps_its_effect() {
        use rtdb_adapter_api::v1::tables::refusal::Effect;

        #[derive(Debug)]
        struct Wrapped(tonic::TimeoutExpired);
        impl std::fmt::Display for Wrapped {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("transport error") }
        }
        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.0) }
        }
        for (path, effect) in [(DATA_READ, Effect::NotApplied), (rtdb_wire::rtdb_paths::TRANSACT, Effect::MayHaveApplied)] {
            let status = lost_call(&Wrapped(tonic::TimeoutExpired(())), forwarded_effect(path));
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{path}");
            assert_eq!(crate::protocol::status::decode_status_refusal(&status).unwrap().effect(), effect, "{path}");
            assert_eq!(lost_call(&std::io::Error::other("reset"), forwarded_effect(path)).code(), tonic::Code::Unknown);
        }
        let ended = Status::from_error(Box::new(Wrapped(tonic::TimeoutExpired(()))));
        let status = lost_open(ended);
        assert_eq!(status.code(), tonic::Code::DeadlineExceeded);
        assert_eq!(crate::protocol::status::decode_status_refusal(&status).unwrap().effect(), Effect::NotApplied);
    }

    #[test]
    fn a_data_read_needs_a_witness() {
        for path in [DATA_READ] {
            assert!(Verb::from_path(path).is_some_and(ingress_step::needs_witness), "{path}");
        }
        for path in [rtdb_paths::TRANSACT, rtdb_paths::CHANGES, "/rtdb.v1.Rtdb/Unknown"] {
            assert!(!Verb::from_path(path).is_some_and(ingress_step::needs_witness), "{path}");
        }
    }

    #[test]
    fn an_ingress_refusal_leaves_only_a_keyed_write_or_an_order_unsettled() {
        use rtdb_adapter_api::v1::tables::{Reason, refusal::Effect};

        for (path, expected) in [
            (rtdb_paths::TRANSACT, Effect::MayHaveApplied),
            (DATA_READ, Effect::NotApplied),
            (admin_paths::CREATE_DATABASE, Effect::MayHaveApplied),
            (admin_paths::DELETE_DATABASE, Effect::MayHaveApplied),
            (admin_paths::DATABASE_STATUS, Effect::NotApplied),
        ] {
            for sent in [false, true] {
                let status = ingress_refusal(Verb::from_path(path), forbidden_status("another pool"), sent);
                assert_eq!(status.code(), tonic::Code::PermissionDenied);
                let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
                assert_eq!(refusal.effect(), expected, "{path}");
                assert_eq!(refusal.appended_nothing, expected == Effect::MayHaveApplied && !sent, "{path}");
                assert!(matches!(refusal.reason(), Some(Reason::Forbidden(_))));
            }
        }
    }

    /// The client that a certificate of `cell-a` for the pool `home` admits, when it was admitted, and its key.
    fn client_of_home() -> (IngressClient, SystemTime, rtdb_crypto::KeyDigest) {
        let ca_key = KeyPair::generate().unwrap();
        let mut ca_params = CertificateParams::default();
        ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
        let ca = ca_params.self_signed(&ca_key).unwrap();
        let issuer = Issuer::new(ca_params, ca_key);
        let key = KeyPair::generate().unwrap();
        let mut params = CertificateParams::default();
        params.extended_key_usages = vec![ExtendedKeyUsagePurpose::ClientAuth];
        params.subject_alt_names = ["urn:rtdb:client-cell:cell-a", "urn:rtdb:client-pool:home"]
            .into_iter().map(|name| SanType::URI(name.try_into().unwrap())).collect();
        let certificate = params.signed_by(&key, &issuer).unwrap();
        let cell = CellName::try_from("cell-a".to_owned()).unwrap();
        let trust = ClientPoolTrust::new(cell, std::slice::from_ref(ca.der())).unwrap();
        let now = UNIX_EPOCH + Duration::from_secs(1_800_000_000);
        let client = trust.client(std::slice::from_ref(certificate.der()), now).unwrap();
        let key = rtdb_crypto::ConnectionProof::from_x509_der(certificate.der()).unwrap().key().unwrap();
        (client, now, key)
    }

    #[test]
    fn ingress_rejects_all_private_directory() {
        for path in rtdb_wire::peer_paths::DIRECTORY {
            let status = refuse_private_exchange(path).unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied, "{path}");
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect, rtdb_adapter_api::v1::tables::refusal::Effect::NotApplied as i32);
        }
        for path in [DATA_READ, rtdb_paths::CHANGES, rtdb_paths::TRANSACT] {
            refuse_private_exchange(path).unwrap();
        }
    }

    /// The homes that a cell knows. It records the generation that each caller was told.
    struct Homes(BTreeMap<[u8; 16], &'static str>, Mutex<Vec<Option<u64>>>);

    impl CellRouter for Homes {
        fn home(&self, database: DatabaseId, told: Option<u64>) -> BoxFuture<'_, Result<Option<PoolName>>> {
            self.1.lock().push(told);
            let pool = self.0.get(&database.0).map(|pool| PoolName::try_from((*pool).to_owned())).transpose();
            Box::pin(async move { pool })
        }

        fn home_by_name<'a>(&'a self, name: &'a str) -> BoxFuture<'a, Result<Option<PoolName>>> {
            self.home(DatabaseId(match name { "orders" => [1; 16], _ => [0; 16] }), None)
        }

        fn candidates(&self, pool: &str, _: &str, _: usize) -> Vec<Candidate> {
            assert_eq!(pool, "home");
            vec![Candidate { node: "node".into(), address: "address".into(), client: None, writer_key: Some([7; 32]) }]
        }
    }

    fn request(path: &str, database: [u8; 16], told: Option<u64>) -> http::Request<()> {
        let mut call = tonic::Request::new(());
        target_database(&mut call, DatabaseTarget { database: DatabaseId(database), told });
        let mut request = http::Request::post(path).body(()).unwrap();
        *request.headers_mut() = call.into_parts().0.into_headers();
        request
    }

    #[tokio::test]
    async fn only_the_resolved_home_can_receive_the_authenticated_request() {
        let (client, now, key) = client_of_home();
        let homes = Homes([([1; 16], "home"), ([2; 16], "owner")].into(), Mutex::default());
        let mut routed = request(rtdb_paths::CHANGES, [1; 16], Some(4));
        routed.headers_mut().append("x-rtdb-require", "typed.positioned-witness-events".parse().unwrap());
        let home = route_database(&homes, &mut routed, &client, "hint").await.unwrap();
        assert_eq!(home.as_str(), "home");
        assert_eq!(*homes.1.lock(), [Some(4)]);
        assert!(!routed.headers().contains_key(DATABASE_TARGET_HEADER));
        assert_eq!(admit_route(&mut routed, &home, &client, client.not_after(), None).unwrap_err().code(), tonic::Code::PermissionDenied);
        admit_route(&mut routed, &home, &client, now, None).unwrap();
        let mut expected = http::HeaderMap::new();
        set_routed_client(&mut expected, &home, &home, key, None);
        assert_eq!(routed.headers()[ROUTED_CLIENT_HEADER], expected[ROUTED_CLIENT_HEADER]);
        assert_eq!(routed.headers().get_all("x-rtdb-require").iter().collect::<Vec<_>>(), ["typed.positioned-witness-events"]);

        let mut foreign = request(DATA_READ, [2; 16], None);
        let owner = route_database(&homes, &mut foreign, &client, "hint").await.unwrap();
        let foreign = admit_route(&mut foreign, &owner, &client, now, None).unwrap_err();
        let absent = route_database(&homes, &mut request(DATA_READ, [3; 16], None), &client, "hint").await.unwrap_err();
        assert_eq!(foreign.code(), tonic::Code::PermissionDenied);
        assert_eq!((absent.code(), absent.message(), absent.details()), (foreign.code(), foreign.message(), foreign.details()));
    }

    #[tokio::test]
    async fn a_database_name_selects_its_home_and_remains_for_the_flight_session() {
        let (client, _, _) = client_of_home();
        let homes = Homes([([1; 16], "home")].into(), Mutex::default());
        let mut call = http::Request::post("/arrow.flight.protocol.FlightService/Handshake")
            .header(DATABASE_HEADER, "orders").body(()).unwrap();
        assert_eq!(route_database(&homes, &mut call, &client, "hint").await.unwrap().as_str(), "home");
        assert_eq!(call.headers()[DATABASE_HEADER], "orders");
        call.headers_mut().append(DATABASE_HEADER, "orders".parse().unwrap());
        assert_eq!(route_database(&homes, &mut call, &client, "hint").await.unwrap_err().code(), tonic::Code::InvalidArgument);
    }

    #[tokio::test]
    async fn only_create_and_account_discovery_can_omit_the_database() {
        let (client, now, _) = client_of_home();
        let homes = Homes(BTreeMap::new(), Mutex::default());
        for path in [admin_paths::CREATE_DATABASE, rtdb_paths::CAPABILITIES] {
            let mut call = http::Request::post(path).body(()).unwrap();
            let home = route_database(&homes, &mut call, &client, "hint").await.unwrap();
            admit_route(&mut call, &home, &client, now, None).unwrap();
            assert!(call.headers().contains_key(ROUTED_CLIENT_HEADER));
        }
        for path in [DATA_READ, rtdb_paths::CHANGES, admin_paths::DATABASE_STATUS, "/other/Capabilities", "/other/CreateDatabase"] {
            let mut call = http::Request::post(path).body(()).unwrap();
            assert_eq!(route_database(&homes, &mut call, &client, "hint").await.unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        let mut create = request(admin_paths::CREATE_DATABASE, [1; 16], None);
        assert_eq!(route_database(&homes, &mut create, &client, "hint").await.unwrap_err().code(), tonic::Code::InvalidArgument);
        for header in [DATABASE_HEADER, ROUTED_CLIENT_HEADER, "x-rtdb-other-target-bin"] {
            let mut call = request(DATA_READ, [1; 16], None);
            call.headers_mut().insert(header, "other".parse().unwrap());
            assert_eq!(route_database(&homes, &mut call, &client, "hint").await.unwrap_err().code(), tonic::Code::InvalidArgument);
        }
        assert!(homes.1.lock().is_empty());
    }
}
