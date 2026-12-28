//! The Cell peer listener's and dialer's admitted channels.
//!
//! A raw TLS stream becomes a [`CellChannel`] only here, after the presented chain verifies at the stream's paired
//! handshake sample and names a peer of this process's own cell.
//! The channel's immutable proof and the stream's single terminal lifetime travel together to the protocol handler.

#[path = "cell_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod cell_step;

use std::{pin::Pin, sync::Arc, task::{Context, Poll}, time::SystemTime};

use bijection_effects::{Tick, WallClock};
use rtdb_net::{NetAddress, NetStream};
use rtdb_value::{error::{Anomaly, Result}};
#[cfg(test)]
use rtdb_domain::names::NodeId;
use tokio::io::{AsyncRead, AsyncWrite, ReadBuf};

use crate::{NodeIdentity, Usage, peer_step};
use rtdb_domain::errors::INVALID_CERTIFICATE;
use rtdb_identity_records::{Certified, subject::same_cell};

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
        let own = self.identity.certified();
        let (stream, peer) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("The Cell peer presented no certificate"))?;
            let peer = self.identity.peer(chain, now, usage)?;
            if !peer_step::may_connect(same_cell(&peer.scope.cell, &own.scope.cell), peer.scope.same_pool(&own.scope), peer.shares_home(&own)) {
                return Err(invalid("The Cell peer certificate names another cell, or another storage domain for this pool"));
            }
            let not_after = peer.not_after;
            Ok((peer, not_after))
        })?;
        let deadline = stream.peer_deadline().ok_or_else(|| invalid("The Cell handshake has no cutoff"))?;
        Ok(CellChannel { stream, deadline, peer, own, usage })
    }
}

/// The immutable proof and protected I/O of one admitted Cell peer handshake.
pub struct CellChannel {
    stream: NetStream,
    deadline: Tick,
    peer: Certified,
    own: Certified,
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
        self.deadline
    }

    pub fn check_live(&mut self) -> Result<()> {
        self.stream.check_peer_lifetime()
    }

    /// Only a serving member may answer a routed RPC for this pool.
    pub fn relay_member(&self, pool: &str) -> Result<RelaySession> {
        if !peer_step::may_answer_as_member(self.may_answer_reads(pool), self.peer.role) {
            return Err(invalid("The relay requires a serving member of the requested data pool"));
        }
        self.session()
    }

    /// A placed read may also go to a certified read follower of the caller's own pool.
    pub fn read_relay(&self, pool: &str) -> Result<RelaySession> {
        if !self.may_answer_reads(pool) {
            return Err(invalid("The relay did not authenticate a server of the requested data pool"));
        }
        self.session()
    }

    fn may_answer_reads(&self, pool: &str) -> bool {
        let peer = &self.peer;
        peer_step::may_answer_reads(
            self.usage == Usage::Server, peer.scope.is_data(), peer.scope.pool() == pool,
            peer.shares_home(&self.own), self.own.scope.is_ingress(), peer.role,
        )
    }

    fn session(&self) -> Result<RelaySession> {
        Ok(RelaySession { fence_us: credential_fence_us(self.peer.not_after)? })
    }

    /// Hands the admitted stream to a protocol driver that keeps its own per-connection proof.
    pub fn into_stream(self) -> NetStream {
        self.stream
    }
}

/// The server certificate on one authenticated pool connection, as a catalog `Credential` (Lean
/// `Logkeeper.Catalog.Credential`): a lease pending at its fence, the certificate's `not_after` in µs since the Unix
/// epoch (`Lease.pendingAt`). Its end is judged on the keeper witness each relayed answer carries
/// (`rtdb_domain::relay::release_allowance`), never on this host's wall clock nor on the handshake's wall-derived
/// cutoff, which only closes the transport.
#[derive(Clone)]
pub struct RelaySession {
    fence_us: i64,
}

impl RelaySession {
    /// One answer on this connection, under the same credential.
    pub fn answer(&self) -> RelayPeer {
        RelayPeer { fence_us: self.fence_us }
    }
}

/// Move-only evidence for a single relayed release: the peer certificate's credential.
pub struct RelayPeer {
    fence_us: i64,
}

impl RelayPeer {
    /// The credential's fence, µs since the Unix epoch: the instant its end is judged at.
    pub fn credential_fence_us(self) -> i64 {
        self.fence_us
    }
}

/// A certificate `not_after` as a credential fence in µs since the Unix epoch, rounded down (a fence never later than
/// the certificate's own end); refused before the epoch or past the `i64` carrier.
fn credential_fence_us(not_after: SystemTime) -> Result<i64> {
    not_after.duration_since(SystemTime::UNIX_EPOCH).ok()
        .and_then(|since| cell_step::fence_micros(since.as_secs(), since.subsec_nanos()))
        .ok_or_else(|| invalid("The relay peer certificate lifetime is outside the credential range"))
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
    use crate::{UrnSubjectCodec, local::LocalAuthority};
    use rtdb_identity_records::{NodeSubject, PoolAddress};
    use rtdb_net::{Acceptance, MemoryNetwork, Network, dial_name};
    use rustls::pki_types::ServerName;

    #[test]
    fn a_fence_is_the_last_whole_microsecond_of_its_certificate() {
        let fence = |after| credential_fence_us(SystemTime::UNIX_EPOCH + after).ok();
        assert_eq!(fence(Duration::new(3, 1_999)), Some(3_000_001));
        assert_eq!(fence(Duration::from_micros(i64::MAX as u64)), Some(i64::MAX));
        assert_eq!(fence(Duration::from_micros(i64::MAX as u64 + 1)), None);
        assert!(credential_fence_us(SystemTime::UNIX_EPOCH - Duration::from_secs(1)).is_err());
    }

    #[tokio::test]
    async fn only_a_pool_member_yields_a_relay() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), UrnSubjectCodec::logkeeper()).unwrap();
        let now = wall.now().to_system_time().unwrap();
        let id = |n| NodeId::new(uuid::Uuid::from_u128(n)).unwrap();
        let obtain = |subject| {
            let caller = authority.caller(subject);
            let trust = authority.trust();
            async move { NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &caller, trust, now).await.unwrap() }
        };
        let data = PoolAddress::new("cell", "pool").unwrap();
        let serving = obtain(NodeSubject::member(id(1), data.clone())).await;
        let network: Arc<dyn Network> = Arc::new(MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let admission = CellAdmission::new(serving.clone(), Arc::clone(&wall));
        let server = serving.server_config(crate::PeerPolicy::Cell(data.cell.clone())).unwrap();
        for (caller, is_control) in [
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
            assert!(channel.relay_member("pool").is_err());
            let outgoing = CellAdmission::new(caller, Arc::clone(&wall)).admit(dialing.await.unwrap().unwrap(), Usage::Server).unwrap();
            assert_eq!(outgoing.relay_member("pool").is_ok(), !is_control);
            assert!(outgoing.read_relay("other").is_err());
        }
    }
}
