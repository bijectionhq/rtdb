use std::{sync::Arc, time::{Duration, SystemTime}};

use rtdb_crypto::KeyDigest;
use bijection_effects::{Monotonic, WallClock};
use rtdb_net::{NetStream, Network, dial_name};
use rtdb_value::{error::{Anomaly, Result}};
use rustls::{ClientConfig, ServerConfig, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{NodeIdentity, PeerPolicy, Trust, Usage, peer_step};
use rtdb_domain::errors::INVALID_CERTIFICATE;
use rtdb_identity_records::NodeSubject;

#[path = "gossip_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gossip_step;
use gossip_step::Refusal;

pub const GOSSIP_ALPN: &[u8] = b"rtdb-membership/4";

pub struct GossipDial {
    /// The process that asks. The server sees no certificate of it.
    pub own: NodeSubject,
    pub trust: Trust,
    pub within: Duration,
}

pub struct GossipTarget<'a> {
    pub pool: &'a str,
    pub node: &'a str,
    pub address: &'a str,
    pub key: KeyDigest,
}

/// Opens only the server-authenticated membership gossip protocol.
pub struct GossipDialer {
    network: Arc<dyn Network>,
    wall: Arc<dyn WallClock>,
    tls: Arc<ClientConfig>,
    scope: GossipDial,
}

impl GossipDialer {
    pub fn bind(scope: GossipDial, network: Arc<dyn Network>, wall: Arc<dyn WallClock>) -> Result<Self> {
        let mut tls = scope.trust.server_client_config(PeerPolicy::Cell(scope.own.scope.cell.clone()))?;
        tls.alpn_protocols = gossip_step::offering(std::mem::take(&mut tls.alpn_protocols), GOSSIP_ALPN);
        Ok(Self { network, wall, tls: Arc::new(tls), scope })
    }

    pub fn monotonic(&self) -> &dyn Monotonic {
        self.network.monotonic().as_ref()
    }

    pub async fn open(&self, target: GossipTarget<'_>) -> Result<GossipChannel> {
        let stream = dial_name(self.network.as_ref(), target.address, self.scope.within).await?;
        let name = ServerName::try_from("rtdb-peer").map_err(|_| refused(Refusal::PeerName))?;
        let stream = stream.secure_client(name, Arc::clone(&self.tls), self.scope.within).await?;
        stream.peer_addr().require_member_family()?;
        if stream.alpn_protocol() != Some(GOSSIP_ALPN) {
            return Err(refused(Refusal::Protocol));
        }
        let (stream, ()) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| self.admit_writer(stream, now, &target))?;
        Ok(GossipChannel(stream))
    }

    /// The end of the certificate of the advertised writer. Every other peer is refused.
    fn admit_writer(&self, stream: &NetStream, now: SystemTime, target: &GossipTarget<'_>) -> Result<((), SystemTime)> {
        let chain = stream.peer_chain().ok_or_else(|| refused(Refusal::NoCertificate))?;
        let peer = self.scope.trust.verify(chain, now, Usage::Server)?;
        let own = &self.scope.own;
        let connects = peer_step::may_connect(peer.scope.cell == own.scope.cell, peer.scope.same_pool(&own.scope), peer.shares_home_of(own));
        if !peer_step::is_pool_member(connects && peer.scope.pool() == target.pool, peer.scope.is_data(), peer.role)
            || !peer_step::is_chosen(peer.node.to_string() == target.node, Some(peer.key == target.key))
        {
            return Err(refused(Refusal::OtherWriter));
        }
        Ok(((), peer.not_after))
    }
}

pub struct GossipChannel(NetStream);

impl GossipChannel {
    pub fn io(&mut self) -> &mut (impl AsyncRead + AsyncWrite + Send + Unpin) {
        &mut self.0
    }

    pub fn check_live(&mut self) -> Result<()> {
        self.0.check_peer_lifetime()
    }
}

/// Listener configuration for a member's passive, keyless-client gossip service.
#[derive(Clone)]
pub struct GossipListener(Arc<ServerConfig>);

impl GossipListener {
    pub fn bind(identity: &NodeIdentity) -> Result<Self> {
        if !peer_step::is_pool_member(true, identity.scope().is_data(), identity.role()) {
            return Err(refused(Refusal::NoMember));
        }
        let mut tls = identity.server_only_config()?;
        tls.alpn_protocols = gossip_step::offering(std::mem::take(&mut tls.alpn_protocols), GOSSIP_ALPN);
        Ok(Self(Arc::new(tls)))
    }

    pub fn config(&self) -> &Arc<ServerConfig> {
        &self.0
    }

    pub fn accept(&self, stream: NetStream) -> Result<GossipServing> {
        if stream.alpn_protocol() != Some(GOSSIP_ALPN) || stream.peer_chain().is_some() {
            return Err(refused(Refusal::OtherListener));
        }
        Ok(GossipServing(stream))
    }
}

pub struct GossipServing(NetStream);

impl GossipServing {
    pub fn io(&mut self) -> &mut (impl AsyncRead + AsyncWrite + Send + Unpin) {
        &mut self.0
    }
}

fn refused(refusal: Refusal) -> Anomaly {
    Anomaly::from_code(INVALID_CERTIFICATE, gossip_step::refusal_text(refusal))
}
