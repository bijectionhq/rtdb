//! One cell-wide client HTTP/2 session, with a pool selected and authorized for each RPC.

use std::{collections::BTreeMap, convert::Infallible, net::SocketAddr, sync::Arc};

use hyper::{body::Incoming, server::conn::http2, service::service_fn};
use hyper_util::rt::{TokioExecutor, TokioIo};
use parking_lot::Mutex;
use rtdb_cell::{peer::Dialer, routing::{Candidate, CellRouter}};
use rtdb_database::delivery::{DeliveryCutoff, egress::{ConnectionEgress, EgressIo}};
use rtdb_effects::{Effects, Tick, WallTime};
use rtdb_grpc::origin::{GATEWAY_ANSWER_DEADLINE_HEADER, set_routed_client};
use rtdb_identity::ingress::{ClientPoolTrust, IngressClient};
use rtdb_net::{NetStream, listen::Listening};
use rtdb_value::{error::{Anomaly, Result}, names::PoolName};
use rtdb_wire::grpc::{anomaly, pool::take_target};
use tokio::sync::OnceCell;
use tonic::{Status, body::Body, codegen::Service, metadata::MetadataMap, transport::{Channel, Endpoint}};
use tower::ServiceExt;

const MAX_CHANNELS: usize = 1024;
const MAX_STREAMS_PER_CLIENT: u32 = 128;
const WATCH_SESSION: &str = "/rtdb.cell.v1.Cell/WatchSession";
const DATA_READ: &str = "/rtdb.data.v1.Data/Read";

/// A passive RPC router. Backend channels are shared by all clients of this ingress.
pub(crate) struct RoutedIngress {
    router: Arc<CellRouter>,
    dialer: Dialer,
    clients: ClientPoolTrust,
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

struct CachedChannel {
    channel: Arc<OnceCell<Channel>>,
    touched: Tick,
}

impl RoutedIngress {
    pub(crate) fn new(router: Arc<CellRouter>, dialer: Dialer, clients: ClientPoolTrust, effects: Effects, candidates: usize) -> Arc<Self> {
        Arc::new(Self { router, dialer, clients, effects, candidates, channels: Mutex::default() })
    }

    pub(crate) async fn serve(self: Arc<Self>, listening: Listening) -> Result<()> {
        listening.run(move |stream| {
            let ingress = Arc::clone(&self);
            async move {
                if let Err(error) = ingress.session(stream).await {
                    tracing::debug!(code = %error.code, "Cell ingress session ended");
                }
            }
        }, |_| async {}).await
    }

    async fn session(self: Arc<Self>, stream: NetStream) -> Result<()> {
        let invalid = || Anomaly::from_code(rtdb_identity::errors::INVALID_CERTIFICATE, "Client certificate required by cell ingress");
        let chain = stream.peer_chain().ok_or_else(invalid)?;
        let now = self.effects.wall().now().to_system_time().ok_or_else(invalid)?;
        let client = Arc::new(self.clients.client(chain, now)?);
        let remote = stream.peer_addr().as_tcp();
        let hint: Arc<str> = format!("{}:{}", stream.server_name().unwrap_or_default(), stream.peer_addr()).into();
        let stream = stream.with_peer_expiry(WallTime::from_system_time(client.not_after()), self.effects.wall().clone())?;
        let fence = Arc::new(ConnectionEgress::default());
        let socket = TokioIo::new(EgressIo::new(stream, fence.clone()));
        let service = service_fn(move |request| {
            let (ingress, client, hint, fence) = (self.clone(), client.clone(), hint.clone(), fence.clone());
            async move {
                let response = ingress.forward(request, &client, &hint, remote, &fence).await;
                Ok::<_, Infallible>(response.unwrap_or_else(|status| rtdb_grpc::status::map_status(status).into_http()))
            }
        });
        http2::Builder::new(TokioExecutor::new()).max_concurrent_streams(MAX_STREAMS_PER_CLIENT)
            .max_header_list_size(8192).serve_connection(socket, service).await
            .map_err(|error| Anomaly::from_code(rtdb_edge::errors::INGRESS_IO, error.to_string()))
    }

    async fn forward(
        &self, mut request: http::Request<Incoming>, client: &IngressClient, hint: &str,
        remote: Option<SocketAddr>, fence: &ConnectionEgress,
    ) -> std::result::Result<http::Response<Body>, Status> {
        let mut metadata = MetadataMap::from_headers(std::mem::take(request.headers_mut()));
        let pool = take_target(&mut metadata)?;
        let now = self.effects.wall().now().to_system_time().ok_or_else(|| Status::unavailable("The cell clock is outside the certificate time range"))?;
        let key = client.authorize(&pool, now).map_err(anomaly)?;
        *request.headers_mut() = metadata.into_headers();
        let watch = request.uri().path() == WATCH_SESSION;
        let read = request.uri().path() == DATA_READ;
        let report_deadline = request.headers().get(GATEWAY_ANSWER_DEADLINE_HEADER).is_some_and(|value| value == "forward");
        request.headers_mut().remove(GATEWAY_ANSWER_DEADLINE_HEADER);
        if !watch {
            request.headers_mut().insert(GATEWAY_ANSWER_DEADLINE_HEADER, http::HeaderValue::from_static("forward"));
        }
        set_routed_client(request.headers_mut(), &pool, &pool, key, remote);
        let mut channel = self.channel(&pool, hint, watch).await?;
        let ready = channel.ready().await.map_err(|_| Status::unavailable("The target pool connection is unavailable"))?;
        let mut response = ready.call(request.map(Body::new)).await
            .map_err(|_| Status::unknown("The routed RPC lost its pool connection"))?;
        self.admit_answer(&response, read, fence)?;
        if !report_deadline {
            response.headers_mut().remove(GATEWAY_ANSWER_DEADLINE_HEADER);
        }
        Ok(response)
    }

    fn admit_answer(&self, response: &http::Response<Body>, read: bool, fence: &ConnectionEgress) -> std::result::Result<(), Status> {
        let refused = || Status::unknown("The pool did not supply a usable answer cutoff");
        let Some(value) = response.headers().get(GATEWAY_ANSWER_DEADLINE_HEADER) else {
            if read && Status::from_header_map(response.headers()).is_none() {
                return Err(refused());
            }
            return Ok(());
        };
        let until = value.to_str().ok().and_then(|value| value.parse().ok()).ok_or_else(refused)?;
        let cutoff = DeliveryCutoff::from_wire_nanos(until, self.effects.monotonic().clone(), self.effects.wall().clone())
            .ok_or_else(refused)?;
        fence.restrict(cutoff).map_err(|_| refused())
    }

    async fn channel(&self, pool: &PoolName, hint: &str, watch: bool) -> std::result::Result<Channel, Status> {
        let candidates = self.router.ranked_members(pool.as_str(), hint).take(self.candidates).collect::<Vec<_>>();
        for member in candidates {
            let Some(key) = member.record.writer_key() else { continue };
            let upstream = Upstream {
                pool: pool.clone(), address: member.record.addr().to_owned(),
                node: member.record.node.as_str().to_owned(), key, watch,
            };
            let cached = self.slot(&upstream);
            let result = cached.get_or_try_init(|| self.connect(pool.clone(), member)).await;
            if let Ok(channel) = result {
                return Ok(channel.clone());
            }
        }
        Err(anomaly(Anomaly::from_code(rtdb_edge::errors::NO_NODE, "The target pool has no reachable serving node")))
    }

    fn slot(&self, upstream: &Upstream) -> Arc<OnceCell<Channel>> {
        let mut channels = self.channels.lock();
        let touched = self.effects.monotonic().now();
        if let Some(entry) = channels.get_mut(upstream) {
            entry.touched = touched;
            return entry.channel.clone();
        }
        if channels.len() >= MAX_CHANNELS
            && let Some(oldest) = channels.iter().min_by_key(|(_, entry)| entry.touched).map(|(key, _)| key.clone())
        {
            channels.remove(&oldest);
        }
        let channel = Arc::new(OnceCell::new());
        channels.insert(upstream.clone(), CachedChannel { channel: channel.clone(), touched });
        channel
    }

    async fn connect(&self, pool: PoolName, member: Candidate) -> std::result::Result<Channel, tonic::transport::Error> {
        let dialer = self.dialer.clone();
        Endpoint::from_static("http://rtdb-pool")
            .connect_with_connector(tower::service_fn(move |_: http::Uri| {
                let (dialer, pool, member) = (dialer.clone(), pool.clone(), member.clone());
                async move { dialer.open_ingress_http2(&pool, &member).await.map(TokioIo::new) }
            }))
            .await
    }
}
