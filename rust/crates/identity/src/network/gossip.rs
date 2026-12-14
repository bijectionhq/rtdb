use std::{sync::Arc, time::Duration};

use rtdb_crypto::KeyDigest;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_net::{NetStream, Network, dial_name};
use rtdb_value::{error::{Anomaly, Result}, names::CellName};
use rustls::{ClientConfig, ServerConfig, pki_types::ServerName};
use tokio::io::{AsyncRead, AsyncWrite};

use crate::{NodeIdentity, PeerPolicy, PoolRole, Trust, Usage, errors::INVALID_CERTIFICATE};

use super::{Role, sealed};

pub const GOSSIP_ALPN: &[u8] = b"rtdb-membership/4";

pub struct GossipDial {
    pub cell: CellName,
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

impl Role for GossipDial {
    type Ports = GossipDialer;
    type Context = Arc<dyn WallClock>;
}

impl sealed::Role for GossipDial {
    fn issue(self, network: &Arc<dyn Network>, wall: &Arc<dyn WallClock>) -> Result<GossipDialer> {
        let mut tls = self.trust.server_client_config(PeerPolicy::Cell(self.cell.clone()))?;
        tls.alpn_protocols.push(GOSSIP_ALPN.to_vec());
        tls.resumption = rustls::client::Resumption::disabled();
        Ok(GossipDialer { network: Arc::clone(network), wall: Arc::clone(wall), tls: Arc::new(tls), scope: self })
    }
}

impl GossipDialer {
    pub fn monotonic(&self) -> &dyn Monotonic {
        self.network.monotonic().as_ref()
    }

    pub async fn open(&self, target: GossipTarget<'_>) -> Result<GossipChannel> {
        let stream = dial_name(self.network.as_ref(), target.address, self.scope.within).await?;
        let name = ServerName::try_from("rtdb-peer").expect("valid peer name");
        let stream = stream.secure_client(name, Arc::clone(&self.tls), self.scope.within).await?;
        stream.peer_addr().require_member_family()?;
        if stream.alpn_protocol() != Some(GOSSIP_ALPN) {
            return Err(invalid("The peer did not negotiate membership gossip"));
        }
        let (stream, ()) = stream.admit_peer_lifetime(Arc::clone(&self.wall), |stream, now| {
            let chain = stream.peer_chain().ok_or_else(|| invalid("Membership server certificate is missing"))?;
            let peer = self.scope.trust.verify(chain, now, Usage::Server)?;
            if peer.scope.cell != self.scope.cell || peer.scope.pool() != target.pool
                || !peer.scope.is_data() || peer.role != PoolRole::Member
                || peer.node.to_string() != target.node || peer.key != target.key
            {
                return Err(invalid("Membership server certificate does not match the advertised writer"));
            }
            Ok(((), peer.not_after))
        })?;
        Ok(GossipChannel(stream))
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
        if !identity.scope().is_data() || identity.role() != PoolRole::Member {
            return Err(invalid("Membership gossip requires a data-pool member identity"));
        }
        let mut tls = identity.server_only_config()?;
        tls.alpn_protocols.push(GOSSIP_ALPN.to_vec());
        tls.session_storage = Arc::new(rustls::server::NoServerSessionStorage {});
        tls.send_tls13_tickets = 0;
        Ok(Self(Arc::new(tls)))
    }

    pub fn config(&self) -> &Arc<ServerConfig> {
        &self.0
    }

    pub fn accept(&self, stream: NetStream) -> Result<GossipServing> {
        if stream.alpn_protocol() != Some(GOSSIP_ALPN) || stream.peer_chain().is_some() {
            return Err(invalid("Membership gossip requires the keyless-client listener"));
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

fn invalid(message: &'static str) -> Anomaly {
    Anomaly::from_code(INVALID_CERTIFICATE, message)
}
