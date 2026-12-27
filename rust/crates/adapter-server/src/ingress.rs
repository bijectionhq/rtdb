//! The cell ingress: one cell-wide client HTTP/2 session, with a pool selected and authorized for each RPC and the
//! call forwarded to a serving node of that pool.

use std::{collections::BTreeMap, convert::Infallible, net::SocketAddr, sync::{Arc, atomic::{AtomicBool, Ordering}}, time::SystemTime};

use futures::future::BoxFuture;
use hyper::{body::Incoming, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use rtdb_cell::peer::Dialer;
use rtdb_cell_membership::routing::Candidate;
use rtdb_database::delivery::egress::StreamEgress;
use rtdb_identity::network_caps::RelaySession;
use crate::data::service::{MAX_MESSAGE_BYTES, RelayAnswer, deadline_exceeded_status, forwarded_commands, from_wire_witness, relay_witness, relayed_feed, relayed_globals, set_relay_witness, to_wire_witness};
use rtdb_database::delivery::RelayWitness;
use bijection_effects::{RelayAnchor, Tick};
use rtdb_effects::Effects;
use rtdb_grpc::origin::{GATEWAY_RELAY_WITNESS_HEADER, set_routed_client};
use rtdb_identity::ingress::{ClientPoolTrust, IngressClient, unauthorized_pool};
use rtdb_net::NetStream;
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::PoolName};
use rtdb_adapter_api::whole_stream::whole_request;
use rtdb_adapter_api::pool_relay::{FAMILY_RELAY_FEATURE, authorized_pool_feature, ingress_only_path};
use rtdb_wire::grpc::pool::{take_database_target, take_target, target};
use tokio::sync::OnceCell;
use tonic::{Status, body::Body, codegen::Service, metadata::MetadataMap, transport::{Channel, Endpoint}};
use tower::ServiceExt;

use crate::protocol::{Verb, ingress_step::{self, KeyClaim, Loss, RouteRefusal, WitnessHeaders}, status::{
    FeedPin, RefusalEffect, feed_open_status, feed_status, forbidden_status, has_terminal_status, status_from_anomaly, status_from_external,
    told_of, unavailable_status, unknown_transport_status, unappended_write_status, unsettled_write_status, write_of,
}};

#[path = "ingress_call_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod ingress_call_step;
mod family;
mod pool_router;
pub use pool_router::PoolRouter;

const MAX_CHANNELS: usize = 1024;
const MAX_STREAMS_PER_CLIENT: u32 = 128;
const WATCH_SESSION: &str = "/rtdb.cell.v1.Cell/WatchSession";
const DATA_READ: &str = "/rtdb.data.v1.Data/Read";

/// A passive RPC router. Backend channels are shared by all clients of this ingress.
pub struct RoutedIngress {
    router: Arc<dyn PoolRouter>,
    dialer: Dialer,
    clients: Arc<ClientPoolTrust>,
    effects: Effects,
    candidates: usize,
    channels: Mutex<BTreeMap<Upstream, CachedChannel>>,
}

#[derive(Clone, Eq, Ord, PartialEq, PartialOrd)]
struct Upstream {
    pool: PoolName,
    address: String,
    node: String,
    key: rtdb_crypto::KeyDigest,
    /// Long-lived watches use a channel that cannot inherit a data answer's delivery cutoff.
    watch: bool,
}

/// One physical connection and the proof from its handshake. Reconnection requires a new pair.
#[derive(Clone)]
struct PoolChannel {
    channel: Channel,
    peer: RelaySession,
    closed: tokio_util::sync::CancellationToken,
}

/// A call whose client may use its pool, with what the ingress decided of its route.
struct RoutedCall {
    request: http::Request<Body>,
    client: Arc<IngressClient>,
    hint: Arc<str>,
    remote: Option<SocketAddr>,
    fence: Arc<StreamEgress>,
    /// Set before the pool can receive any of the call.
    sent: Arc<AtomicBool>,
    pool: PoolName,
    route: ingress_step::Forward,
    watch: bool,
    /// Whether the answer needs the witness of a keeper.
    bounded: bool,
    /// Whether the caller sees that witness.
    report_deadline: bool,
}

struct CachedChannel {
    channel: Arc<OnceCell<PoolChannel>>,
    touched: Tick,
}

impl RoutedIngress {
    /// Routes over `router`'s pool members, dialled through `dialer`, for the clients `clients` admits; each call tries
    /// at most `candidates` members of its pool.
    pub fn new(
        router: Arc<dyn PoolRouter>, dialer: Dialer, clients: ClientPoolTrust, effects: Effects, candidates: usize,
    ) -> Arc<Self> {
        Arc::new(Self { router, dialer, clients: Arc::new(clients), effects, candidates, channels: Mutex::default() })
    }

    /// Backend channels spawn transport tasks on the worker that first dials them.
    pub fn for_worker(&self) -> Arc<Self> {
        Arc::new(Self {
            router: self.router.clone(), dialer: self.dialer.clone(), clients: self.clients.clone(),
            effects: self.effects.clone(), candidates: self.candidates, channels: Mutex::default(),
        })
    }

    /// Serves one HTTP/2 session terminated by the cell's client listener.
    pub async fn serve(self: Arc<Self>, stream: NetStream) -> Result<()> {
        let (stream, client) = stream.admit_peer_lifetime(self.effects.wall().clone(), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| {
                Anomaly::from_code(rtdb_identity::errors::INVALID_CERTIFICATE, "Client certificate required by cell ingress")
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
        // HTTP/2 can poll each forwarding path on a separate task; each forwarded call is fenced by its own egress.
        let service = service_fn(move |request: http::Request<Incoming>| -> BoxFuture<'static, std::result::Result<http::Response<Body>, Infallible>> {
            let (ingress, client, hint, fence) = (self.clone(), client.clone(), hint.clone(), Arc::new(StreamEgress::default()));
            let (connection, clock) = (connection.clone(), Arc::clone(self.effects.monotonic()));
            Box::pin(async move {
                let request = whole_request(request.map(Body::new));
                let verb = Verb::from_path(request.uri().path());
                let sent = Arc::new(AtomicBool::new(false));
                let response = ingress.forward(request, client, hint, remote, Arc::clone(&fence), Arc::clone(&sent)).await;
                let response = response.unwrap_or_else(|status| {
                    rtdb_grpc::status::map_status(ingress_refusal(verb, status, sent.load(Ordering::SeqCst))).into_http()
                });
                Ok(rtdb_grpc::egress::fenced(response, fence, connection, clock))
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
            .map_err(|error| Anomaly::from_code(rtdb_cell::edge::errors::INGRESS_IO, error.to_string()))
    }

    fn forward(
        self: Arc<Self>, mut request: http::Request<Body>, client: Arc<IngressClient>, hint: Arc<str>,
        remote: Option<SocketAddr>, fence: Arc<StreamEgress>, sent: Arc<AtomicBool>,
    ) -> BoxFuture<'static, std::result::Result<http::Response<Body>, Status>> {
        Box::pin(async move {
            if rtdb_effects::buggify!("adapter_server.ingress.yield_before_forward", 100_000) {
                rtdb_effects::yield_now().await;
            }
            route_database(self.router.as_ref(), &mut request).await?;
            let now = self.effects.wall().now().to_system_time().ok_or_else(|| unavailable_status("The cell clock is outside the certificate time range", RefusalEffect::NotApplied))?;
            let pool = admit_route(&mut request, &client, now, remote)?;
            let watch = request.uri().path() == WATCH_SESSION;
            let read = request.uri().path() == DATA_READ;
            let bounded = Verb::from_path(request.uri().path()).is_some_and(ingress_step::needs_witness);
            let route = ingress_step::forward(
                read.then(|| family::requires_family_hits(request.headers())),
                authorized_pool_feature(request.uri().path()) == Some(FAMILY_RELAY_FEATURE),
                request.uri().path() == rtdb_adapter_api::data_paths::CHANGES,
                request.uri().path() == rtdb_adapter_api::data_paths::SUBSCRIBE_GLOBAL_CHANGES,
            );
            let WitnessHeaders { ask_pool, report_deadline } = ingress_step::witness_headers(
                watch, request.headers().get(GATEWAY_RELAY_WITNESS_HEADER).map(|value| value == "forward"),
            );
            request.headers_mut().remove(GATEWAY_RELAY_WITNESS_HEADER);
            if ask_pool {
                request.headers_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, http::HeaderValue::from_static("forward"));
            }
            self.forward_routed(RoutedCall {
                request, client, hint, remote, fence, sent, pool, route, watch, bounded, report_deadline,
            }).await
        })
    }

    fn forward_routed(
        self: Arc<Self>, call: RoutedCall,
    ) -> BoxFuture<'static, std::result::Result<http::Response<Body>, Status>> {
        use ingress_step::Forward;
        Box::pin(async move {
            let RoutedCall {
                request, client, hint, remote, fence, sent, pool, route, watch, bounded, report_deadline,
            } = call;
            let mut channel = match route {
                Forward::Family => return Ok(self.forward_family(request, client, hint, remote, pool, fence, report_deadline).await),
                Forward::Member => return Ok(self.forward_member_exchange(request, pool, hint, fence, report_deadline).await),
                Forward::Changes => {
                    let channel = Arc::clone(&self).channel(pool, hint, watch).await?;
                    return Ok(self.forward_changes(request, channel, report_deadline).await);
                }
                Forward::Globals => {
                    let channel = Arc::clone(&self).channel(pool, hint, watch).await?;
                    return Ok(self.forward_globals(request, channel, report_deadline).await);
                }
                Forward::Direct => Arc::clone(&self).channel(pool, hint, watch).await?,
            };
            let after_handoff = forwarded_effect(request.uri().path());
            let anchor = RelayAnchor::sample(self.effects.monotonic());
            let mut response = Self::send(&mut channel.channel, request, after_handoff, &sent).await?;
            self.admit_answer(&mut response, bounded, &channel.peer, &fence, &anchor, after_handoff)?;
            if !report_deadline {
                response.headers_mut().remove(GATEWAY_RELAY_WITNESS_HEADER);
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
                unavailable_status("The target pool connection is unavailable", RefusalEffect::NotApplied)
            })?;
            sent.store(true, Ordering::SeqCst);
            ready.call(request).await.map_err(|error| lost_call(&error, after_handoff))
        })
    }

    async fn forward_changes(
        &self, request: http::Request<Body>, upstream: PoolChannel, report_deadline: bool,
    ) -> http::Response<Body> {
        use crate::protocol::{change_feed::pin_asked, decode::data::CheckedRequestCodec, proto};
        use futures::StreamExt as _;
        let monotonic = Arc::clone(self.effects.monotonic());
        let wall = Arc::clone(self.effects.wall());
        let call = move |request: tonic::Request<tonic::Streaming<proto::ChangesCommand>>| async move {
            let (metadata, _, commands) = request.into_parts();
            let (forwarded, mut failed) = forwarded_commands(commands);
            let asks = Arc::new(AtomicBool::new(false));
            let asked = Arc::clone(&asks);
            let forwarded = forwarded.inspect(move |command| {
                if pin_asked(command) == FeedPin::Asked {
                    asked.store(true, Ordering::SeqCst);
                }
            });
            let pin = move || ingress_call_step::feed_claim(asks.load(Ordering::SeqCst), FeedPin::Asked, FeedPin::Unasked);
            let mut client = rtdb_adapter_api::DataClient::new(upstream.channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES);
            let request = tonic::Request::from_parts(metadata, Default::default(), forwarded);
            let anchor = RelayAnchor::sample(&monotonic);
            let response = client.changes(request).await.map_err(|error| lost_open(pin(), error))?;
            let (mut metadata, mut replies, extensions) = response.into_parts();
            metadata.remove(GATEWAY_RELAY_WITNESS_HEADER);
            let stream = async_stream::try_stream! {
                while let Some(reply) = replies.message().await? {
                    yield reply;
                }
                ingress_call_step::feed_end(failed.try_recv())?;
            };
            let released = relayed_feed(Box::pin(stream), upstream.peer, anchor, monotonic, wall, report_deadline)
                .map(move |reply| reply.map_err(|error| feed_status(pin(), error)));
            Ok::<_, Status>(tonic::Response::from_parts(metadata, released, extensions))
        };
        crate::dispatch::grpc(CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))
            .streaming(crate::dispatch::Handler::new(call), request).await
    }

    /// Forwards a subscription to named globals. Each page is spent through the pool channel that answered.
    async fn forward_globals(
        &self, request: http::Request<Body>, upstream: PoolChannel, report_deadline: bool,
    ) -> http::Response<Body> {
        use crate::protocol::{decode::data::CheckedRequestCodec, proto};
        let monotonic = Arc::clone(self.effects.monotonic());
        let wall = Arc::clone(self.effects.wall());
        let call = move |request: tonic::Request<proto::SubscribeGlobalChangesRequest>| async move {
            let (metadata, _, body) = request.into_parts();
            let mut client = rtdb_adapter_api::DataClient::new(upstream.channel)
                .max_decoding_message_size(MAX_MESSAGE_BYTES).max_encoding_message_size(MAX_MESSAGE_BYTES);
            let request = tonic::Request::from_parts(metadata, Default::default(), body);
            let anchor = RelayAnchor::sample(&monotonic);
            let response = client.subscribe_global_changes(request).await.map_err(lost_subscription)?;
            let (mut metadata, mut pages, extensions) = response.into_parts();
            metadata.remove(GATEWAY_RELAY_WITNESS_HEADER);
            let stream = async_stream::try_stream! {
                while let Some(page) = pages.message().await.map_err(lost_subscription)? {
                    yield page;
                }
            };
            let released = relayed_globals(Box::pin(stream), upstream.peer, anchor, monotonic, wall, report_deadline);
            Ok::<_, Status>(tonic::Response::from_parts(metadata, released, extensions))
        };
        crate::dispatch::grpc(CheckedRequestCodec::default(), Some(MAX_MESSAGE_BYTES), Some(MAX_MESSAGE_BYTES))
            .server_streaming(crate::dispatch::Handler::new(call), request).await
    }

    fn admit_answer(
        &self, response: &mut http::Response<Body>, bounded: bool, peer: &RelaySession, fence: &StreamEgress,
        anchor: &RelayAnchor, after_handoff: RefusalEffect,
    ) -> std::result::Result<(), Status> {
        let refused = || unknown_transport_status("The pool did not supply a usable keeper witness for its answer", after_handoff);
        let mut values = response.headers().get_all(GATEWAY_RELAY_WITNESS_HEADER).iter();
        use ingress_step::Answer;
        let value = match ingress_step::answer(
            values.next(), values.next().is_some(), bounded, has_terminal_status(response.headers()),
        ) {
            Answer::Refuse => return Err(refused()),
            Answer::Plain => return Ok(()),
            Answer::StatusOnly => {
                *response.body_mut() = Body::empty();
                return Ok(());
            }
            Answer::Check(value) => value,
        };
        let witness = value.to_str().ok().and_then(rtdb_database::delivery::parse_relay_witness_header).ok_or_else(refused)?;
        let witness = RelayAnswer::new(peer, witness, anchor, self.effects.monotonic())
            .and_then(|answer| answer.admit(fence)).ok_or_else(refused)?;
        let value = rtdb_database::delivery::relay_witness_header(&witness).parse().map_err(|_| refused())?;
        response.headers_mut().insert(GATEWAY_RELAY_WITNESS_HEADER, value);
        Ok(())
    }

    fn channel(self: Arc<Self>, pool: PoolName, hint: Arc<str>, watch: bool) -> BoxFuture<'static, std::result::Result<PoolChannel, Status>> {
        Box::pin(async move {
            for member in self.router.candidates(&pool, &hint, self.candidates) {
                let Some(key) = member.record.writer_key() else { continue };
                let upstream = Upstream {
                    pool: pool.clone(), address: member.record.addr().to_owned(),
                    node: member.record.node.as_str().to_owned(), key, watch,
                };
                let cached = self.slot(&upstream);
                let expected = pool.clone();
                let dialer = self.dialer.clone();
                let result = cached.get_or_try_init(move || -> BoxFuture<'static, _> {
                    Box::pin(Self::connect(dialer, expected, member))
                }).await;
                if let Ok(channel) = result {
                    return Ok(channel.clone());
                }
            }
            let error = Anomaly::from_code(rtdb_cell::edge::errors::NO_NODE, "The target pool has no reachable serving node");
            Err(status_from_anomaly(error, RefusalEffect::NotApplied))
        })
    }

    fn slot(&self, upstream: &Upstream) -> Arc<OnceCell<PoolChannel>> {
        use ingress_step::Slot;
        let mut channels = self.channels.lock();
        let touched = self.effects.monotonic().now();
        let used = channels.len();
        let existing = channels.get_mut(upstream).map(|entry| {
            let closed = entry.channel.get().map(|connection| connection.closed.is_cancelled());
            (entry, closed)
        });
        match ingress_step::slot_action(existing, used, MAX_CHANNELS) {
            Slot::Reuse(entry) => {
                entry.touched = touched;
                return entry.channel.clone();
            }
            Slot::EvictOldest => {
                if let Some(oldest) = channels.iter().min_by_key(|(_, entry)| entry.touched).map(|(key, _)| key.clone()) {
                    channels.remove(&oldest);
                }
            }
            Slot::Install => {}
        }
        let channel = Arc::new(OnceCell::new());
        channels.insert(upstream.clone(), CachedChannel { channel: channel.clone(), touched });
        channel
    }

    async fn connect(dialer: Dialer, pool: PoolName, member: Candidate) -> Result<PoolChannel> {
        let connection = dialer.open_ingress_http2(&pool, &member).await?;
        let peer = connection.relay_member(pool.as_str())?;
        let closed = tokio_util::sync::CancellationToken::new();
        let stream = connection.into_stream().with_guard(closed.clone().drop_guard());
        let channel = rtdb_grpc::client::channel(Endpoint::from_static("http://rtdb-pool"), stream).await
            .map_err(|error| Anomaly::from_code(rtdb_cell::edge::errors::INGRESS_IO, error.to_string()))?;
        Ok(PoolChannel { channel, peer, closed })
    }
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
fn lost_open(pin: FeedPin, error: Status) -> Status {
    match ingress_step::loss(passed_deadline(&error), pin, error) {
        Loss::Deadline(pin) => feed_status(pin, deadline_exceeded_status(RefusalEffect::NotApplied)),
        Loss::Channel(pin, error) => feed_open_status(pin, error),
    }
}

/// The answer to a subscription that the pool refused or did not answer. It changes nothing.
fn lost_subscription(error: Status) -> Status {
    match ingress_step::loss(passed_deadline(&error), RefusalEffect::NotApplied, error) {
        Loss::Deadline(effect) => deadline_exceeded_status(effect),
        Loss::Channel(effect, error) => status_from_external(error, effect),
    }
}

/// The answer to a call that the pool did not answer.
fn lost_call(error: &(dyn std::error::Error + 'static), effect: RefusalEffect) -> Status {
    match ingress_step::loss(passed_deadline(error), effect, ()) {
        Loss::Deadline(effect) => deadline_exceeded_status(effect),
        Loss::Channel(effect, ()) => unknown_transport_status("The routed RPC lost its pool connection", effect),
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

/// Puts the pool in place of the database that a request names, as its caller would have named it. [`admit_route`]
/// judges it like any other, so what the certificate grants stays the same.
async fn route_database<B>(router: &dyn PoolRouter, request: &mut http::Request<B>) -> std::result::Result<(), Status> {
    let mut call = tonic::Request::new(());
    *call.metadata_mut() = MetadataMap::from_headers(std::mem::take(request.headers_mut()));
    let database = take_database_target(call.metadata_mut()).map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
    if let Some(database) = database {
        let pool = router.home(database.target).await.and_then(|pool| {
            pool.filter(|home| database.granted_pool.as_ref().is_none_or(|grant| grant == home))
                .ok_or_else(unauthorized_pool)
        })
            .map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
        target(&mut call, &pool);
    }
    *request.headers_mut() = call.into_parts().0.into_headers();
    Ok(())
}

fn admit_route<B>(
    request: &mut http::Request<B>, client: &IngressClient, now: SystemTime, remote: Option<SocketAddr>,
) -> std::result::Result<PoolName, Status> {
    let mut metadata = MetadataMap::from_headers(std::mem::take(request.headers_mut()));
    let target = take_target(&mut metadata).map_err(|status| status_from_external(status, RefusalEffect::NotApplied))?;
    let feature = authorized_pool_feature(request.uri().path());
    let authorized_pool = ingress_step::authorizing_pool(
        ingress_only_path(request.uri().path()), feature.is_some(), &target.pool, target.authorized_pool.as_ref(),
    ).map_err(|refusal| forbidden_status(match refusal {
        RouteRefusal::Private => "The family scan exchange is private to cell ingress",
        RouteRefusal::NoHome => "This RPC does not allow an authorized pool",
    }))?;
    let key = client.authorize(authorized_pool, now).map_err(|error| status_from_anomaly(error, RefusalEffect::NotApplied))?;
    *request.headers_mut() = metadata.into_headers();
    if let Some(feature) = ingress_step::relay_requirement(authorized_pool != &target.pool, feature) {
        request.headers_mut().append("x-rtdb-require", http::HeaderValue::from_static(feature));
    }
    set_routed_client(request.headers_mut(), &target.pool, authorized_pool, key, remote);
    Ok(target.pool)
}

#[cfg(test)]
mod tests {
    use super::*;
    use prost::Message;
    use rcgen::{BasicConstraints, CertificateParams, ExtendedKeyUsagePurpose, IsCa, Issuer, KeyPair, SanType};
    use rtdb_domain::names::CellName;
    use rtdb_adapter_api::pool_relay::OWNER_RELAY_FEATURE;
    use rtdb_wire::{gateway::v1::RoutedClient, grpc::pool::{DATABASE_TARGET_HEADER, DatabaseTarget, POOL_TARGET_HEADER, target_database, target_owner_feed}};
    use std::time::{Duration, UNIX_EPOCH};

    #[test]
    fn a_lost_forwarded_exchange_keeps_its_transport_code_and_typed_effect() {
        use rtdb_adapter_api::data::v1::refusal::{Effect, Reason};

        use rtdb_adapter_api::{cell_paths, data_paths};

        for (path, expected) in [
            (DATA_READ, Effect::NotApplied),
            (WATCH_SESSION, Effect::NotApplied),
            (cell_paths::POOL_ENVELOPE, Effect::NotApplied),
            (data_paths::SUBMIT, Effect::MayHaveApplied),
            (cell_paths::CREATE, Effect::MayHaveApplied),
        ] {
            let status = unknown_transport_status("lost exchange", forwarded_effect(path));
            assert_eq!(status.code(), tonic::Code::Unknown);
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect, expected as i32);
            assert!(matches!(refusal.reason, Some(Reason::Unavailable(_))));
        }
    }

    #[test]
    fn a_forwarded_call_that_reaches_its_deadline_says_so_and_keeps_its_effect() {
        use rtdb_adapter_api::data::v1::refusal::Effect;

        #[derive(Debug)]
        struct Wrapped(tonic::TimeoutExpired);
        impl std::fmt::Display for Wrapped {
            fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result { f.write_str("transport error") }
        }
        impl std::error::Error for Wrapped {
            fn source(&self) -> Option<&(dyn std::error::Error + 'static)> { Some(&self.0) }
        }
        for (path, effect) in [(DATA_READ, Effect::NotApplied), (rtdb_adapter_api::data_paths::SUBMIT, Effect::MayHaveApplied)] {
            let status = lost_call(&Wrapped(tonic::TimeoutExpired(())), forwarded_effect(path));
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{path}");
            assert_eq!(crate::protocol::status::decode_status_refusal(&status).unwrap().effect(), effect, "{path}");
            assert_eq!(lost_call(&std::io::Error::other("reset"), forwarded_effect(path)).code(), tonic::Code::Unknown);
        }
        for (pin, effect) in [(FeedPin::Unasked, Effect::NotApplied), (FeedPin::Asked, Effect::MayHaveApplied)] {
            let ended = Status::from_error(Box::new(Wrapped(tonic::TimeoutExpired(()))));
            assert_eq!(ended.code(), tonic::Code::Cancelled, "the transport's own word for it");
            let status = lost_open(pin, ended);
            assert_eq!(status.code(), tonic::Code::DeadlineExceeded, "{pin:?}");
            assert_eq!(crate::protocol::status::decode_status_refusal(&status).unwrap().effect(), effect, "{pin:?}");
            assert_eq!(lost_open(pin, Status::cancelled("the pool")).code(), tonic::Code::Cancelled, "{pin:?}");
        }
    }

    #[test]
    fn a_recovery_certificate_read_needs_a_witness_like_every_writer_port_read() {
        use rtdb_adapter_api::data_paths;

        for path in [DATA_READ, data_paths::READ_FENCES, data_paths::READ_RECOVERY_CERTIFICATE] {
            assert!(Verb::from_path(path).is_some_and(ingress_step::needs_witness), "{path}");
        }
        for path in [data_paths::SUBMIT, data_paths::CHANGES, "/rtdb.data.v1.Data/Unknown"] {
            assert!(!Verb::from_path(path).is_some_and(ingress_step::needs_witness), "{path}");
        }
    }

    #[test]
    fn an_ingress_refusal_leaves_only_a_keyed_write_or_an_order_unsettled() {
        use rtdb_adapter_api::{cell_paths, data_paths, data::v1::refusal::{Effect, Reason}};

        for (path, expected) in [
            (data_paths::SUBMIT, Effect::MayHaveApplied),
            (DATA_READ, Effect::NotApplied),
            (cell_paths::CREATE, Effect::MayHaveApplied),
            (cell_paths::DROP, Effect::MayHaveApplied),
            (cell_paths::HEADS, Effect::NotApplied),
        ] {
            for sent in [false, true] {
                let status = ingress_refusal(Verb::from_path(path), forbidden_status("another pool"), sent);
                assert_eq!(status.code(), tonic::Code::PermissionDenied);
                let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
                assert_eq!(refusal.effect(), expected, "{path}");
                assert_eq!(refusal.appended_nothing, expected == Effect::MayHaveApplied && !sent, "{path}");
                assert!(matches!(refusal.reason, Some(Reason::Forbidden(_))));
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
    fn the_ingress_authorizes_the_root_pool_and_forwards_only_supported_cross_pool_routes() {
        let (client, now, key) = client_of_home();
        let home = PoolName::try_from("home".to_owned()).unwrap();
        let owner = PoolName::try_from("owner".to_owned()).unwrap();
        let other = PoolName::try_from("other".to_owned()).unwrap();
        let request = |path: &str, pool: &PoolName, authorized_pool: Option<&PoolName>| {
            let mut call = tonic::Request::new(());
            call.metadata_mut().append("x-rtdb-require", "changes.pin-bound".parse().unwrap());
            match authorized_pool {
                Some(home) => target_owner_feed(&mut call, pool, home),
                None => target(&mut call, pool),
            }
            let mut request = http::Request::builder().uri(path).body(()).unwrap();
            *request.headers_mut() = call.metadata().clone().into_headers();
            request
        };

        for (path, feature) in [
            ("/rtdb.data.v1.Data/Changes", OWNER_RELAY_FEATURE),
            ("/rtdb.data.v1.Data/SealedChanges", OWNER_RELAY_FEATURE),
            ("/rtdb.data.v1.Data/FamilyMemberPage", FAMILY_RELAY_FEATURE),
            ("/rtdb.data.v1.Data/DescendantBindingProbe", FAMILY_RELAY_FEATURE),
        ] {
            let mut routed = request(path, &owner, Some(&home));
            assert_eq!(admit_route(&mut routed, &client, now, None).unwrap(), owner);
            let metadata = MetadataMap::from_headers(routed.into_parts().0.headers);
            assert!(metadata.get_bin(POOL_TARGET_HEADER).is_none());
            let features: Vec<_> = metadata.get_all("x-rtdb-require").iter().map(|value| value.to_str().unwrap()).collect();
            assert_eq!(features, ["changes.pin-bound", feature]);
            assert!(features.into_iter().all(crate::protocol::requirement::has_feature), "a node of this release knows what its ingress adds");
            let bytes = metadata.get_bin("x-rtdb-routed-client-bin").unwrap().to_bytes().unwrap();
            let forwarded = RoutedClient::decode(bytes).unwrap();
            assert_eq!(forwarded.pool, owner.as_str());
            assert_eq!(forwarded.authorized_pool, home.as_str());
            assert_eq!(forwarded.key.as_slice(), key.as_slice());

            for mut refused in [request(path, &owner, None), request(path, &owner, Some(&other)), request(path, &home, Some(&other))] {
                assert_eq!(admit_route(&mut refused, &client, now, None).unwrap_err().code(), tonic::Code::PermissionDenied);
            }
            let mut expired = request(path, &owner, Some(&home));
            assert_eq!(
                admit_route(&mut expired, &client, client.not_after(), None).unwrap_err().code(),
                tonic::Code::PermissionDenied,
            );
        }
        for private in [rtdb_adapter_api::data_paths::FAMILY_SCAN, rtdb_adapter_api::data_paths::FAMILY_RELAY_CAPABILITIES] {
            let mut attempted = request(private, &home, None);
            let status = admit_route(&mut attempted, &client, now, None).unwrap_err();
            assert_eq!(status.code(), tonic::Code::PermissionDenied);
            let refusal = crate::protocol::status::decode_status_refusal(&status).unwrap();
            assert_eq!(refusal.effect, rtdb_adapter_api::data::v1::refusal::Effect::NotApplied as i32);
            assert!(matches!(refusal.reason, Some(rtdb_adapter_api::data::v1::refusal::Reason::Forbidden(_))));
        }
        for path in [DATA_READ, "/rtdb.data.v1.Data/Submit", WATCH_SESSION, "/rtdb.data.v1.Data/ChangesOther"] {
            let mut refused = request(path, &owner, Some(&home));
            assert_eq!(admit_route(&mut refused, &client, now, None).unwrap_err().code(), tonic::Code::PermissionDenied);
            let mut direct = request(path, &home, None);
            assert_eq!(admit_route(&mut direct, &client, now, None).unwrap(), home);
            assert_eq!(direct.headers().get_all("x-rtdb-require").iter().count(), 1);
        }

        // The ingress adds no name to a Cell call and removes none, so the serving node judges what the caller named.
        for path in [WATCH_SESSION, rtdb_adapter_api::cell_paths::HEADS, rtdb_adapter_api::cell_paths::CREATE] {
            let mut relayed = request(path, &home, None);
            admit_route(&mut relayed, &client, now, None).unwrap();
            assert_eq!(relayed.headers().get_all("x-rtdb-require").iter().collect::<Vec<_>>(), ["changes.pin-bound"], "{path}");
            crate::protocol::requirement::require_known_features(relayed.headers()).unwrap();

            let mut unknown = request(path, &home, None);
            unknown.headers_mut().append("x-rtdb-require", "typed.future".parse().unwrap());
            admit_route(&mut unknown, &client, now, None).unwrap();
            let refused = crate::protocol::requirement::require_known_features(unknown.headers()).unwrap_err();
            let detail = crate::protocol::status::decode_status_refusal(&refused).unwrap();
            assert!(matches!(detail.reason,
                Some(rtdb_adapter_api::data::v1::refusal::Reason::Unsupported(feature)) if feature.feature == "typed.future"), "{path}");
        }
    }

    /// The homes that a cell knows. It records the generation that each caller was told.
    struct Homes(BTreeMap<[u8; 16], &'static str>, Mutex<Vec<Option<u64>>>);

    impl PoolRouter for Homes {
        fn home(&self, target: DatabaseTarget) -> BoxFuture<'_, Result<Option<PoolName>>> {
            self.1.lock().push(target.told);
            let pool = self.0.get(&target.database.0).map(|pool| PoolName::try_from((*pool).to_owned())).transpose();
            Box::pin(async move { pool })
        }

        fn candidates(&self, _: &PoolName, _: &str, _: usize) -> Vec<Candidate> { Vec::new() }
    }

    #[tokio::test]
    async fn a_request_that_names_a_database_is_judged_by_the_pool_that_the_router_found() {
        let (client, now, _) = client_of_home();
        let (granted, elsewhere, unknown) = ([1; 16], [2; 16], [3; 16]);
        let homes = Homes([(granted, "home"), (elsewhere, "owner")].into(), Mutex::default());
        let request = |database: [u8; 16], told: Option<u64>| {
            let mut call = tonic::Request::new(());
            target_database(&mut call, DatabaseTarget { database: rtdb_value::coord::DatabaseId(database), told }, None);
            let mut request = http::Request::builder().uri(DATA_READ).body(()).unwrap();
            *request.headers_mut() = call.metadata().clone().into_headers();
            request
        };

        let mut routed = request(granted, Some(4));
        route_database(&homes, &mut routed).await.unwrap();
        assert_eq!(admit_route(&mut routed, &client, now, None).unwrap().as_str(), "home");
        let metadata = MetadataMap::from_headers(routed.into_parts().0.headers);
        assert!(metadata.get_bin(DATABASE_TARGET_HEADER).is_none());
        assert!(metadata.get_bin(POOL_TARGET_HEADER).is_none());
        assert_eq!(*homes.1.lock(), [Some(4)]);

        let mut foreign = request(elsewhere, None);
        route_database(&homes, &mut foreign).await.unwrap();
        let foreign = admit_route(&mut foreign, &client, now, None).unwrap_err();
        let absent = route_database(&homes, &mut request(unknown, None)).await.unwrap_err();
        assert_eq!(foreign.code(), tonic::Code::PermissionDenied);
        assert_eq!((absent.code(), absent.message(), absent.details()), (foreign.code(), foreign.message(), foreign.details()),
            "the caller does not learn whether the database exists");
    }

    #[tokio::test]
    async fn a_pool_scoped_grant_cannot_follow_a_database_outside_its_pool() {
        let homes = Homes([([1; 16], "home"), ([2; 16], "owner")].into(), Mutex::default());
        let pool = PoolName::try_from("home".to_owned()).unwrap();
        let request = |id| {
            let mut call = tonic::Request::new(());
            let target = DatabaseTarget { database: rtdb_value::coord::DatabaseId(id), told: Some(8) };
            target_database(&mut call, target, Some(&pool));
            let mut request = http::Request::builder().uri(DATA_READ).body(()).unwrap();
            *request.headers_mut() = call.metadata().clone().into_headers();
            request
        };
        let mut home = request([1; 16]);
        route_database(&homes, &mut home).await.unwrap();
        let (client, now, _) = client_of_home();
        assert_eq!(admit_route(&mut home, &client, now, None).unwrap(), pool);
        let moved = route_database(&homes, &mut request([2; 16])).await.unwrap_err();
        let absent = route_database(&homes, &mut request([3; 16])).await.unwrap_err();
        assert_eq!(moved.code(), tonic::Code::PermissionDenied);
        assert_eq!((absent.code(), absent.message(), absent.details()), (moved.code(), moved.message(), moved.details()));
        assert_eq!(*homes.1.lock(), [Some(8); 3]);
    }

    #[tokio::test]
    async fn a_request_that_names_its_pool_does_not_ask_the_router_for_a_home() {
        let homes = Homes(BTreeMap::new(), Mutex::default());
        let mut call = tonic::Request::new(());
        target(&mut call, &PoolName::try_from("home".to_owned()).unwrap());
        let mut request = http::Request::builder().uri(DATA_READ).body(()).unwrap();
        *request.headers_mut() = call.metadata().clone().into_headers();
        let named = request.headers().clone();
        route_database(&homes, &mut request).await.unwrap();
        assert_eq!(*request.headers(), named);
        assert!(homes.1.lock().is_empty());

        target_database(&mut call, DatabaseTarget { database: rtdb_value::coord::DatabaseId([1; 16]), told: None }, None);
        *request.headers_mut() = call.metadata().clone().into_headers();
        assert_eq!(route_database(&homes, &mut request).await.unwrap_err().code(), tonic::Code::InvalidArgument);
    }
}
