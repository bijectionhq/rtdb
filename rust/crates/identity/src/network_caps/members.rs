use std::{future::Future, marker::PhantomData, pin::Pin, sync::Arc, task::{Context, Poll}, time::Duration};

use rtdb_crypto::KeyDigest;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_net::{
    Acceptance, BoundListener, NetAddress, NetStream, Network, dial_name, timeout,
    listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening},
};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::NodeId};
use rustls::{ClientConfig, ServerConfig, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};
use tokio_util::sync::CancellationToken;

use crate::{Certified, NodeIdentity, PeerPolicy, PoolAddress, PoolRole, Usage, errors::INVALID_CERTIFICATE};

use super::{Role, sealed};

pub enum Job {}
pub enum Cache {}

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
    pub listener: MemberListener<Cache>,
}

impl Role for JobClient {
    type Ports = MemberDialer<Job>;
    type Context = MemberContext;
}

impl sealed::Role for JobClient {
    fn issue(self, network: &Arc<dyn Network>, context: &MemberContext) -> Result<MemberDialer<Job>> {
        MemberDialer::bind(network, context, Duration::from_secs(10))
    }
}

impl Role for JobServer {
    type Ports = MemberListener<Job>;
    type Context = MemberContext;
}

impl sealed::Role for JobServer {
    fn issue(self, network: &Arc<dyn Network>, context: &MemberContext) -> Result<MemberListener<Job>> {
        MemberListener::bind(network, context)
    }
}

impl Role for CachePeer {
    type Ports = CachePorts;
    type Context = MemberContext;
}

impl sealed::Role for CachePeer {
    fn issue(self, network: &Arc<dyn Network>, context: &MemberContext) -> Result<CachePorts> {
        Ok(CachePorts {
            dialer: MemberDialer::bind(network, context, self.0)?,
            listener: MemberListener::bind(network, context)?,
        })
    }
}

/// Evidence selected by the pool's membership owner for this dial.
pub struct NamedMember<'a> {
    pub scope: &'a PoolAddress,
    pub node: NodeId,
    pub address: &'a str,
    pub key: Option<KeyDigest>,
}

pub struct MemberDialer<P> {
    network: Arc<dyn Network>,
    peer: MemberContext,
    tls: Arc<ClientConfig>,
    within: Duration,
    protocol: PhantomData<P>,
}

impl<P> MemberDialer<P> {
    fn bind(network: &Arc<dyn Network>, peer: &MemberContext, within: Duration) -> Result<Self> {
        Ok(Self {
            network: Arc::clone(network),
            tls: peer.identity.client_config(peer.policy()?)?,
            peer: peer.clone(),
            within,
            protocol: PhantomData,
        })
    }

    pub fn scope(&self) -> PoolAddress {
        self.peer.identity.scope()
    }

    pub async fn open(&self, target: NamedMember<'_>) -> Result<MemberChannel<P>> {
        if target.scope != &self.scope() {
            return Err(invalid("The destination must be in the bound data pool"));
        }
        timeout(self.network.monotonic().as_ref(), self.within, async {
            let stream = dial_name(self.network.as_ref(), target.address, self.within).await?;
            stream.peer_addr().require_member_family()?;
            let name = ServerName::try_from("rtdb-peer").expect("valid peer name");
            let stream = stream.secure_client(name, Arc::clone(&self.tls), self.within).await?;
            self.peer.admit(stream, Usage::Server, Some(target))
        }).await.ok_or_else(|| Anomaly::from_code(rtdb_net::errors::DIAL_FAILED, "Member handshake timed out"))?
    }
}

/// Runs a dedicated, mutually authenticated endpoint on the supplied listener.
pub struct MemberListener<P> {
    peer: MemberContext,
    tls: Arc<ServerConfig>,
    clock: Arc<dyn Monotonic>,
    protocol: PhantomData<P>,
}

impl<P: Send + 'static> MemberListener<P> {
    fn bind(network: &Arc<dyn Network>, peer: &MemberContext) -> Result<Self> {
        Ok(Self {
            tls: peer.identity.server_config(peer.policy()?)?,
            peer: peer.clone(),
            clock: Arc::clone(network.monotonic()),
            protocol: PhantomData,
        })
    }

    pub async fn run<F, Fut>(
        self, listener: Box<dyn BoundListener>, cancel: CancellationToken, serve: F,
    ) -> Result<()>
    where
        F: Fn(MemberChannel<P>) -> Fut + Send + Sync + 'static,
        Fut: Future<Output = ()> + Send + 'static,
    {
        let listening = Listening::new(
            listener,
            ListenerMode::Tls { acceptance: Acceptance::Tls(self.tls), alpn_protocols: Vec::new() },
            AcceptConfig::default(),
            Arc::new(AcceptMetrics::default()),
            self.clock,
            cancel,
        );
        listening.run(move |stream| {
            let admitted = self.peer.admit(stream, Usage::Client, None);
            let serve = admitted.ok().map(&serve);
            async move {
                if let Some(serve) = serve { serve.await; }
            }
        }, |_| async {}).await
    }
}

impl MemberContext {
    fn policy(&self) -> Result<PeerPolicy> {
        let scope = self.identity.scope();
        if !scope.is_data() || self.identity.role() != PoolRole::Member {
            return Err(invalid("The job and cache endpoints require a data-pool member identity"));
        }
        Ok(PeerPolicy::Pool(scope))
    }

    fn admit<P>(&self, stream: NetStream, usage: Usage, target: Option<NamedMember<'_>>) -> Result<MemberChannel<P>> {
        stream.peer_addr().require_member_family()?;
        // Jobs and cache use separate listeners with no negotiated ALPN.
        if stream.alpn_protocol().is_some() {
            return Err(invalid("The dedicated member endpoint does not negotiate an ALPN"));
        }
        let (stream, peer) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("The member certificate is missing"))?;
            let peer = self.identity.peer(chain, now, usage)?;
            if peer.scope != self.identity.scope() || peer.role != PoolRole::Member {
                return Err(invalid("The certificate must name a member of this data pool"));
            }
            if let Some(target) = target {
                if peer.node != target.node || target.key.is_some_and(|key| peer.key != key) {
                    return Err(invalid("The certificate does not match the selected member"));
                }
            }
            let cutoff = peer.not_after;
            Ok((peer, cutoff))
        })?;
        Ok(MemberChannel { stream, peer, protocol: PhantomData })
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

    pub fn peer_node(&self) -> NodeId {
        self.peer.node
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
    use crate::{NodeSubject, UrnSubjectCodec, local::LocalAuthority, network_caps::bind};
    use rtdb_net::MemoryNetwork;
    use tokio::io::AsyncWriteExt;

    #[tokio::test]
    async fn cache_dial_refuses_a_replaced_process_and_a_mismatched_writer_key() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let scope = PoolAddress::new("cell", "pool").unwrap();
        let id = |n| NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let issue = |node| authority.caller(NodeSubject::member(node, scope.clone()));
        let caller = NodeIdentity::obtain(&issue(id(1)), authority.trust(), now).await.unwrap();
        let serving = NodeIdentity::obtain(&issue(id(2)), authority.trust(), now).await.unwrap();
        let serving_key = serving.key_digest();
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(NetAddress::memory("cache")).await.unwrap();
        let within = Duration::from_secs(5);
        let context = |identity| MemberContext { identity, wall: Arc::clone(&wall) };
        let endpoint = bind(CachePeer(within), &network, &context(serving)).unwrap().listener;
        let cancel = CancellationToken::new();
        let task = tokio::spawn(endpoint.run(listener, cancel.clone(), |mut channel| async move {
            let _ = channel.shutdown().await;
        }));
        let client = bind(CachePeer(within), &network, &context(caller)).unwrap().dialer;
        let target = |node, key| NamedMember { scope: &scope, node, key: Some(key), address: "mem://cache" };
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
