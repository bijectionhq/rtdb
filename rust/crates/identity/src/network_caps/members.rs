#[path = "members_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod members_step;

use std::{future::Future, marker::PhantomData, pin::Pin, sync::Arc, task::{Context, Poll}, time::{Duration, SystemTime}};

use rtdb_crypto::KeyDigest;
use bijection_effects::{Monotonic, WallClock};
use rtdb_net::{
    Acceptance, BoundListener, Hello, NetAddress, NetStream, Network, dial_name, timeout,
    listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening},
};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_budget::shares::Shares;
use rtdb_domain::{names::NodeId};
use rustls::{ClientConfig, ServerConfig, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

use crate::{NodeIdentity, PeerPolicy, Usage, peer_step};
use rtdb_domain::errors::INVALID_CERTIFICATE;
use rtdb_identity_records::{Certified, PoolAddress, member::NamedMember};

use super::{Role, sealed};

/// A pool-member protocol: an ALPN on the member's one peer listener, admitted only between members of one data pool.
pub trait MemberProtocol: protocol::Sealed + Send + Sync + 'static {
    const ALPN: &'static [u8];
}

mod protocol {
    pub trait Sealed {}
}

/// The writers' job dispatch to the pool's workers.
pub enum Job {}
/// The zone peer cache between a pool's nodes and workers.
pub enum Cache {}

impl protocol::Sealed for Job {}
impl MemberProtocol for Job {
    const ALPN: &'static [u8] = b"rtdb-jobs/1";
}

impl protocol::Sealed for Cache {}
impl MemberProtocol for Cache {
    const ALPN: &'static [u8] = b"rtdb-cache/1";
}

pub struct JobClient;
pub struct JobServer;
pub struct CachePeer(pub Duration);

#[derive(Clone)]
pub struct MemberContext {
    pub identity: NodeIdentity,
    pub wall: Arc<dyn WallClock>,
}

pub struct CachePorts {
    pub dialer: MemberDialer<Cache>,
    pub acceptor: MemberAcceptor<Cache>,
}

impl Role for JobClient {
    type Ports = MemberDialer<Job>;
    type Context = MemberContext;
}

impl sealed::Role for JobClient {
    fn issue(self, network: &Arc<dyn Network>, context: &MemberContext) -> Result<MemberDialer<Job>> {
        context.dialer(network, None)
    }
}

impl Role for JobServer {
    type Ports = MemberAcceptor<Job>;
    type Context = MemberContext;
}

impl sealed::Role for JobServer {
    fn issue(self, _network: &Arc<dyn Network>, context: &MemberContext) -> Result<MemberAcceptor<Job>> {
        MemberAcceptor::bind(context)
    }
}

impl Role for CachePeer {
    type Ports = CachePorts;
    type Context = MemberContext;
}

impl sealed::Role for CachePeer {
    fn issue(self, network: &Arc<dyn Network>, context: &MemberContext) -> Result<CachePorts> {
        Ok(CachePorts {
            dialer: context.dialer(network, Some(self.0))?,
            acceptor: MemberAcceptor::bind(context)?,
        })
    }
}

pub struct MemberDialer<P> {
    network: Arc<dyn Network>,
    peer: MemberContext,
    tls: Arc<ClientConfig>,
    within: Duration,
    protocol: PhantomData<P>,
}

impl<P: MemberProtocol> MemberDialer<P> {
    fn bind(network: &Arc<dyn Network>, peer: &MemberContext, within: Duration) -> Result<Self> {
        let mut tls = peer.identity.client_config(peer.policy()?)?;
        Arc::make_mut(&mut tls).alpn_protocols = members_step::only_protocol(P::ALPN);
        Ok(Self {
            network: Arc::clone(network),
            tls,
            peer: peer.clone(),
            within,
            protocol: PhantomData,
        })
    }

    pub fn scope(&self) -> PoolAddress {
        self.peer.identity.scope()
    }

    /// Dials the member's peer listener and negotiates `P`'s ALPN on it.
    pub async fn open(&self, target: NamedMember<'_>) -> Result<MemberChannel<P>> {
        let bound = self.scope();
        if !members_step::same_destination(target.scope.cell == bound.cell, target.scope.pool == bound.pool) {
            return Err(invalid("The destination must be in the bound data pool"));
        }
        timeout(self.network.monotonic().as_ref(), self.within, self.handshake(target))
            .await.ok_or_else(|| Anomaly::from_code(rtdb_net::errors::DIAL_FAILED, "Member handshake timed out"))?
    }

    /// Dials a target in the bound pool, secures the connection and admits the peer.
    async fn handshake(&self, target: NamedMember<'_>) -> Result<MemberChannel<P>> {
        let stream = dial_name(self.network.as_ref(), target.address, self.within).await?;
        stream.peer_addr().require_member_family()?;
        let name = ServerName::try_from("rtdb-peer").map_err(|_| invalid("Invalid peer name"))?;
        let stream = stream.secure_client(name, Arc::clone(&self.tls), self.within).await?;
        self.peer.admit(stream, Usage::Server, Some(target))
    }
}

/// Admits one pool-member protocol's connections on a member's peer listener; [`MemberAcceptor::route`] gives what it
/// serves each admitted channel.
pub struct MemberAcceptor<P> {
    peer: MemberContext,
    tls: Arc<ServerConfig>,
    protocol: PhantomData<P>,
}

impl<P: MemberProtocol> MemberAcceptor<P> {
    fn bind(peer: &MemberContext) -> Result<Self> {
        let mut tls = peer.identity.server_config(peer.policy()?)?;
        Arc::make_mut(&mut tls).alpn_protocols = members_step::only_protocol(P::ALPN);
        Ok(Self { tls, peer: peer.clone(), protocol: PhantomData })
    }

    /// The route that admits `P`'s connections and serves each admitted channel with `serve`.
    pub fn route<F, Fut>(self, serve: F) -> MemberRoute
    where
        F: Fn(MemberChannel<P>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let Self { peer, tls, .. } = self;
        let trust = peer.identity.trust().clone();
        MemberRoute {
            alpn: P::ALPN,
            tls,
            named: Arc::new(move |stream| trust.named(stream.peer_chain()?).ok().map(|peer| peer.node)),
            serve: Arc::new(move |stream| match peer.admit::<P>(stream, Usage::Client, None) {
                Ok(channel) => Box::pin(serve(channel)),
                Err(error) => {
                    tracing::debug!(code = error.code.name, "Member connection refused");
                    Box::pin(async {})
                }
            }),
        }
    }
}

type Served = Pin<Box<dyn Future<Output = ()> + Send>>;

/// One pool-member protocol a peer listener serves: chosen by the ClientHello's ALPN, handshaken under the pool's
/// member policy, then admitted and served.
#[derive(Clone)]
pub struct MemberRoute {
    alpn: &'static [u8],
    tls: Arc<ServerConfig>,
    /// The node a handshaken stream's certificate names.
    named: Arc<dyn Fn(&NetStream) -> Option<NodeId> + Send + Sync>,
    serve: Arc<dyn Fn(NetStream) -> Served + Send + Sync>,
}

impl MemberRoute {
    pub fn alpn(&self) -> &'static [u8] {
        self.alpn
    }

    /// The server configuration for a ClientHello offering this route's ALPN.
    pub fn chosen(routes: &[Self], hello: &Hello<'_>) -> Option<Arc<ServerConfig>> {
        routes.iter().find(|route| members_step::offered(&hello.alpn, route.alpn)).map(|route| Arc::clone(&route.tls))
    }

    /// The route for a handshaken stream whose negotiated ALPN names one.
    pub fn negotiated<'a>(routes: &'a [Self], stream: &NetStream) -> Option<&'a Self> {
        let alpn = stream.alpn_protocol();
        routes.iter().find(|route| members_step::negotiated(alpn, route.alpn))
    }

    /// Admits the handshaken stream as a pool member and serves it; a refused stream is closed.
    pub fn serve(&self, stream: NetStream) -> Pin<Box<dyn Future<Output = ()> + Send>> {
        (self.serve)(stream)
    }
}

/// Serves `routes` as a process's whole peer listener, for a process that speaks only pool-member protocols. One member
/// that keeps its connections leaves a quarter of them for the others, whichever protocols it speaks. `accepts` counts them.
pub async fn serve_member_routes(
    listener: Box<dyn BoundListener>, accepts: Arc<AcceptMetrics>, routes: Vec<MemberRoute>, clock: Arc<dyn Monotonic>, cancel: CancellationToken,
) -> Result<()> {
    let routes: Arc<[MemberRoute]> = routes.into();
    let chosen = Arc::clone(&routes);
    let choose = move |hello: &Hello<'_>| MemberRoute::chosen(&chosen, hello)
        .ok_or_else(|| invalid("The member listener serves no protocol the client offered"));
    let config = AcceptConfig::default();
    let members = Shares::of(config.max_connections);
    let listening = Listening::new(
        listener,
        ListenerMode::Tls { acceptance: Acceptance::ByHello(Arc::new(choose)), alpn_protocols: Vec::new() },
        config,
        accepts,
        clock,
        cancel,
    );
    listening.run(move |stream| {
        let served = MemberRoute::negotiated(&routes, &stream).and_then(|route| {
            let node = (route.named)(&stream)?;
            let Some(share) = members.take(node) else {
                tracing::warn!(%node, "Member connection refused: the member's share of the connections is in use");
                return None;
            };
            Some(route.serve(stream.with_guard(share)))
        });
        async move {
            if let Some(served) = served { served.await; }
        }
    }, |_| async {}).await
}

impl MemberContext {
    fn dialer<P: MemberProtocol>(&self, network: &Arc<dyn Network>, within: Option<Duration>) -> Result<MemberDialer<P>> {
        MemberDialer::bind(network, self, members_step::dial_timeout(within, Duration::from_secs(10)))
    }

    fn policy(&self) -> Result<PeerPolicy> {
        let scope = self.identity.scope();
        if !peer_step::is_pool_member(true, scope.is_data(), self.identity.role()) {
            return Err(invalid("The job and cache endpoints require a data-pool member identity"));
        }
        Ok(PeerPolicy::Pool(scope))
    }

    fn admit<P: MemberProtocol>(&self, stream: NetStream, usage: Usage, target: Option<NamedMember<'_>>) -> Result<MemberChannel<P>> {
        stream.peer_addr().require_member_family()?;
        if !members_step::negotiated(stream.alpn_protocol(), P::ALPN) {
            return Err(invalid("The member connection did not negotiate its protocol's ALPN"));
        }
        let (stream, peer) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| self.admit_member(stream, now, usage, target))?;
        Ok(MemberChannel { stream, peer, protocol: PhantomData })
    }

    /// The peer and the end of its certificate, if it is a member of this pool and the `target` where one is chosen.
    fn admit_member(
        &self, stream: &NetStream, now: SystemTime, usage: Usage, target: Option<NamedMember<'_>>,
    ) -> Result<(Certified, SystemTime)> {
        let chain = stream.peer_chain().ok_or_else(|| invalid("The member certificate is missing"))?;
        let peer = self.identity.peer(chain, now, usage)?;
        if !peer_step::is_pool_member(peer.shares_home(&self.identity.certified()), peer.scope.is_data(), peer.role) {
            return Err(invalid("The certificate must name a member of this data pool"));
        }
        if let Some(target) = target {
            if !peer_step::is_chosen(peer.node == target.node, target.key.map(|key| peer.key == key)) {
                return Err(invalid("The certificate does not match the selected member"));
            }
        }
        let cutoff = peer.not_after;
        Ok((peer, cutoff))
    }
}

/// The immutable proof and protected I/O of the exact admitted member handshake.
pub struct MemberChannel<P> {
    stream: NetStream,
    peer: Certified,
    protocol: PhantomData<P>,
}

impl<P> MemberChannel<P> {
    pub fn peer_addr(&self) -> &NetAddress {
        self.stream.peer_addr()
    }

    #[cfg(test)]
    pub fn peer_node(&self) -> NodeId {
        self.peer.node
    }

    /// What the peer's certificate says of it. Whether the pool still holds it as a member is for the caller to ask.
    pub fn peer(&self) -> &Certified {
        &self.peer
    }

    pub fn peer_key(&self) -> KeyDigest {
        self.peer.key
    }

    pub fn check_live(&mut self) -> Result<()> {
        self.stream.check_peer_lifetime()
    }
}

impl<P: Unpin> AsyncRead for MemberChannel<P> {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl<P: Unpin> AsyncWrite for MemberChannel<P> {
    fn poll_write(mut self: Pin<&mut Self>, cx: &mut Context<'_>, bytes: &[u8]) -> Poll<std::io::Result<usize>> {
        Pin::new(&mut self.stream).poll_write(cx, bytes)
    }

    fn poll_flush(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_flush(cx)
    }

    fn poll_shutdown(mut self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_shutdown(cx)
    }
}

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_CERTIFICATE, message)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{UrnSubjectCodec, local::LocalAuthority, network_caps::bind};
    use rtdb_identity_records::NodeSubject;
    use rtdb_net::MemoryNetwork;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn one_member_that_keeps_its_connections_leaves_some_for_another() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let scope = PoolAddress::new("cell", "pool").unwrap();
        let id = |n| NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let mut identities = Vec::new();
        for node in 1..=3 {
            let caller = authority.caller(NodeSubject::member(id(node), scope.clone()));
            identities.push(NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &caller, authority.trust(), now).await.unwrap());
        }
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("members")).await.unwrap();
        let within = Duration::from_secs(5);
        let context = |n: usize| MemberContext { identity: identities[n].clone(), wall: Arc::clone(&wall) };
        let key = identities[1].key_digest();
        let route = bind(CachePeer(within), &network, &context(1)).unwrap().acceptor.route(|mut channel| async move {
            use tokio::io::AsyncReadExt as _;
            let _ = channel.write_all(b"!").await;
            let _ = channel.read_u8().await;
        });
        let cancel = CancellationToken::new();
        let task = tokio::spawn(serve_member_routes(listener, Arc::default(), vec![route], network.monotonic().clone(), cancel.clone()));
        let target = || NamedMember { scope: &scope, node: id(2), key: Some(key), address: "mem://members" };
        let answers = |channel: MemberChannel<Cache>| async move {
            use tokio::io::AsyncReadExt as _;
            let mut channel = channel;
            channel.read_u8().await.ok().map(|_| channel)
        };
        let greedy = bind(CachePeer(within), &network, &context(0)).unwrap().dialer;
        let mut kept = Vec::new();
        for _ in 0..192 {
            kept.push(answers(greedy.open(target()).await.unwrap()).await.expect("a place in the member's share"));
        }
        if let Ok(channel) = greedy.open(target()).await {
            assert!(answers(channel).await.is_none(), "one member took more than its share");
        }
        let other = bind(CachePeer(within), &network, &context(2)).unwrap().dialer;
        assert!(answers(other.open(target()).await.unwrap()).await.is_some());
        cancel.cancel();
        task.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn cache_dial_refuses_a_replaced_process_and_a_mismatched_writer_key() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let scope = PoolAddress::new("cell", "pool").unwrap();
        let id = |n| NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let issue = |node| authority.caller(NodeSubject::member(node, scope.clone()));
        let caller = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &issue(id(1)), authority.trust(), now).await.unwrap();
        let serving = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &issue(id(2)), authority.trust(), now).await.unwrap();
        let serving_key = serving.key_digest();
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("cache")).await.unwrap();
        let within = Duration::from_secs(5);
        let context = |identity| MemberContext { identity, wall: Arc::clone(&wall) };
        let route = bind(CachePeer(within), &network, &context(serving)).unwrap().acceptor.route(|mut channel| async move {
            let _ = channel.shutdown().await;
        });
        let cancel = CancellationToken::new();
        let task = tokio::spawn(serve_member_routes(listener, Arc::default(), vec![route], network.monotonic().clone(), cancel.clone()));
        let client = bind(CachePeer(within), &network, &context(caller)).unwrap().dialer;
        let target = |node, key| NamedMember { scope: &scope, node, key: Some(key), address: "mem://cache" };
        for elsewhere in [PoolAddress::new("other", "pool").unwrap(), PoolAddress::new("cell", "other").unwrap()] {
            let outside = NamedMember { scope: &elsewhere, ..target(id(2), serving_key) };
            assert!(matches!(client.open(outside).await, Err(error) if error.code == INVALID_CERTIFICATE));
        }
        assert!(matches!(client.open(target(id(3), serving_key)).await, Err(error) if error.code == INVALID_CERTIFICATE));
        assert!(matches!(client.open(target(id(2), [0; 32])).await, Err(error) if error.code == INVALID_CERTIFICATE));
        let mut channel = client.open(target(id(2), serving_key)).await.unwrap();
        assert_eq!(channel.peer_node(), id(2));
        assert_eq!(channel.peer_key(), serving_key);
        assert!(channel.check_live().is_ok());
        cancel.cancel();
        task.await.unwrap().unwrap();
    }
}
