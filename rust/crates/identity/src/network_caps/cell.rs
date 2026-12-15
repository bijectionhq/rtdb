//! The Cell peer listener's and dialer's admitted channels.
//!
//! A raw TLS stream becomes a [`CellChannel`] only here, after the presented chain verifies at the stream's paired
//! handshake sample and names a peer of this process's own cell.
//! The channel's immutable proof and the stream's single terminal lifetime travel together to the protocol handler.

use std::{pin::Pin, sync::Arc, task::{Context, Poll}, time::SystemTime};

use rtdb_crypto::KeyDigest;
use rtdb_effects::{Tick, WallClock};
use rtdb_net::{NetAddress, NetStream};
use rtdb_value::{error::{Anomaly, Result}};
use rtdb_domain::{names::{CellName, NodeId}};
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{Certified, NodeIdentity, PoolAddress, PoolRole, Usage, errors::INVALID_CERTIFICATE};

/// Admits TLS streams of the Cell peer protocols to channels bound to a verified peer of this process's cell.
#[derive(Clone)]
pub struct CellAdmission {
    identity: NodeIdentity,
    wall: Arc<dyn WallClock>,
}

impl CellAdmission {
    pub fn new(identity: NodeIdentity, wall: Arc<dyn WallClock>) -> Self {
        Self { identity, wall }
    }

    pub fn identity(&self) -> &NodeIdentity {
        &self.identity
    }

    pub fn wall(&self) -> &Arc<dyn WallClock> {
        &self.wall
    }

    /// Verifies the presented chain at the stream's paired handshake sample and installs its exclusive cutoff.
    pub fn admit(&self, stream: NetStream, usage: Usage) -> Result<CellChannel> {
        stream.peer_addr().require_member_family()?;
        let own = self.identity.scope();
        let (stream, peer) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("The Cell peer presented no certificate"))?;
            let peer = self.identity.peer(chain, now, usage)?;
            if peer.scope.cell != own.cell {
                return Err(invalid("The Cell peer certificate names another cell"));
            }
            let not_after = peer.not_after;
            Ok((peer, not_after))
        })?;
        Ok(CellChannel { stream, peer, own, usage })
    }
}

/// The immutable proof and protected I/O of one admitted Cell peer handshake.
pub struct CellChannel {
    stream: NetStream,
    peer: Certified,
    own: PoolAddress,
    usage: Usage,
}

impl CellChannel {
    pub fn peer(&self) -> &Certified {
        &self.peer
    }

    pub fn peer_addr(&self) -> &NetAddress {
        self.stream.peer_addr()
    }

    pub fn alpn_protocol(&self) -> Option<&[u8]> {
        self.stream.alpn_protocol()
    }

    /// The exclusive monotonic cutoff of this exact handshake.
    pub fn deadline(&self) -> Tick {
        self.stream.peer_deadline().expect("Cell admission installs the handshake cutoff")
    }

    pub fn check_live(&mut self) -> Result<()> {
        self.stream.check_peer_lifetime()
    }

    /// The certified control-pool member of this exact cell that authenticated this handshake.
    pub fn control_operator(&self) -> Result<ControlOperator> {
        let peer = &self.peer;
        if peer.scope.cell != self.own.cell || !peer.scope.is_control() || peer.role != PoolRole::Member {
            return Err(invalid("The operator is not a certified control member of this cell"));
        }
        Ok(ControlOperator { cell: peer.scope.cell.clone(), node: peer.node, key: peer.key, not_after: peer.not_after })
    }

    /// Only a serving member may answer a routed RPC for this pool.
    pub fn relay_member(&self, pool: &str) -> Result<RelaySession> {
        if self.peer.role != PoolRole::Member {
            return Err(invalid("The relay requires a serving member"));
        }
        self.read_relay(pool)
    }

    /// A placed read may also go to a certified read follower of the caller's own pool.
    pub fn read_relay(&self, pool: &str) -> Result<RelaySession> {
        let peer = &self.peer;
        let route = self.own.same_pool(&peer.scope)
            || (self.own.is_ingress() && peer.role == PoolRole::Member);
        if self.usage != Usage::Server || !route || !peer.scope.is_data() || peer.scope.pool() != pool {
            return Err(invalid("The relay did not authenticate a server of the requested data pool"));
        }
        Ok(RelaySession { deadline: self.deadline(), not_after: peer.not_after })
    }

    /// Hands the admitted stream to a protocol driver that keeps its own per-connection proof.
    pub fn into_stream(self) -> NetStream {
        self.stream
    }
}

/// The server certificate lifetime on one authenticated pool connection.
#[derive(Clone)]
pub struct RelaySession {
    deadline: Tick,
    not_after: SystemTime,
}

impl RelaySession {
    /// One answer on this connection, inheriting both exclusive handshake bounds.
    pub fn answer(&self) -> RelayPeer {
        RelayPeer { deadline: self.deadline, not_after: self.not_after }
    }
}

/// Move-only evidence for a single relayed release.
pub struct RelayPeer {
    deadline: Tick,
    not_after: SystemTime,
}

impl RelayPeer {
    pub fn into_bounds(self) -> (Tick, SystemTime) {
        (self.deadline, self.not_after)
    }
}

/// A control-pool member's identity as one admitted Cell channel proved it.
/// Only [`CellChannel::control_operator`] constructs it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ControlOperator {
    cell: CellName,
    node: NodeId,
    key: KeyDigest,
    not_after: SystemTime,
}

impl ControlOperator {
    pub fn cell(&self) -> &CellName {
        &self.cell
    }

    pub fn node(&self) -> NodeId {
        self.node
    }

    pub fn key(&self) -> KeyDigest {
        self.key
    }

    pub fn not_after(&self) -> SystemTime {
        self.not_after
    }
}

impl AsyncRead for CellChannel {
    fn poll_read(mut self: Pin<&mut Self>, cx: &mut Context<'_>, buf: &mut ReadBuf<'_>) -> Poll<std::io::Result<()>> {
        Pin::new(&mut self.stream).poll_read(cx, buf)
    }
}

impl AsyncWrite for CellChannel {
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
    use std::time::Duration;

    use super::*;
    use crate::{NodeSubject, UrnSubjectCodec, local::LocalAuthority};
    use rtdb_net::{Acceptance, BoundListener, MemoryNetwork, Network, dial_name};
    use rustls::pki_types::ServerName;

    #[tokio::test]
    async fn only_a_control_member_of_the_admitting_cell_yields_an_operator() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::rtdb()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let id = |n| NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let obtain = |subject| {
            let caller = authority.caller(subject);
            let trust = authority.trust();
            async move { NodeIdentity::obtain(&caller, trust, now).await.unwrap() }
        };
        let data = PoolAddress::new("cell", "pool").unwrap();
        let serving = obtain(NodeSubject::member(id(1), data.clone())).await;
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let admission = CellAdmission::new(serving.clone(), Arc::clone(&wall));
        let server = serving.server_config(crate::PeerPolicy::Cell(data.cell.clone())).unwrap();
        for (caller, operator) in [
            (NodeSubject::member(id(2), PoolAddress::control("cell").unwrap()), true),
            (NodeSubject::member(id(3), data.clone()), false),
        ] {
            let caller = obtain(caller).await;
            let mut listener = network.bind(NetAddress::memory("peer")).await.unwrap();
            let client = caller.client_config(crate::PeerPolicy::Cell(data.cell.clone())).unwrap();
            let dialing = {
                let network = Arc::clone(&network);
                tokio::spawn(async move {
                    let stream = dial_name(network.as_ref(), "mem://peer", Duration::from_secs(5)).await.unwrap();
                    stream.secure_client(ServerName::try_from("rtdb-peer").unwrap(), client, Duration::from_secs(5)).await
                })
            };
            let accepted = listener.accept().await.unwrap().secure_server(&Acceptance::Tls(Arc::clone(&server)), Duration::from_secs(5)).await.unwrap();
            let channel = admission.admit(accepted, Usage::Client).unwrap();
            assert_eq!(channel.peer().node, caller.certified().node);
            let proved = channel.control_operator();
            assert_eq!(proved.is_ok(), operator);
            if let Ok(proved) = proved {
                assert_eq!((proved.node(), proved.key()), (id(2), caller.key_digest()));
            }
            assert!(channel.relay_member("pool").is_err());
            let outgoing = CellAdmission::new(caller, Arc::clone(&wall)).admit(dialing.await.unwrap().unwrap(), Usage::Server).unwrap();
            assert_eq!(outgoing.relay_member("pool").is_ok(), !operator);
            assert!(outgoing.read_relay("other").is_err());
        }
    }
}
