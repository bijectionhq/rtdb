use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_effects::WallClock;
use rtdb_identity::{Trust, Usage, PeerPolicy};
use rtdb_store::{Tag, register::{Millis, Pool}};
use rtdb_value::error::{Anomaly, AnomalyCategory, Result};
use serde::{Deserialize, Serialize};
use tokio::{io::{AsyncReadExt, AsyncWriteExt}, net::TcpStream};
use tokio_rustls::{TlsConnector, rustls::pki_types::ServerName};

use super::{Membership, PoolSnapshot};
use crate::{peer::Transport, peer_protocol::{read_frame, write_frame}, rank::Candidate};

pub(crate) const ALPN: &[u8] = b"rtdb-membership/1";
const GOSSIP_PROTOCOL_ID: &str = "rtdb.peer.gossip.v1";
const EXCHANGE_WITHIN: Duration = Duration::from_secs(2);
const MAXIMUM_SNAPSHOT_BYTES: usize = 128 << 20;

#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Version {
    entity_tag: Option<String>,
    generation: Option<String>,
}

impl From<&Tag> for Version {
    fn from(tag: &Tag) -> Self {
        Self { entity_tag: tag.entity_tag().map(str::to_owned), generation: tag.generation().map(str::to_owned) }
    }
}

#[derive(Serialize, Deserialize)]
enum MembershipReply {
    Unavailable,
    Unchanged,
    Changed { version: Version, bytes: u32 },
}

pub struct MembershipClient {
    tls: TlsConnector,
    trust: Trust,
}

impl MembershipClient {
    pub fn from_pem(cell: &str, pem: &[u8]) -> Result<Self> {
        Self::new(cell, Trust::from_pem(pem, Arc::new(rtdb_log::keeper::subject::LogkeeperSubjectCodec))?)
    }

    pub fn new(cell: &str, trust: Trust) -> Result<Self> {
        let mut tls = trust.server_client_config(PeerPolicy::Cell(rtdb_value::names::CellName::try_from(cell.to_owned())?))?;
        tls.alpn_protocols.push(ALPN.to_vec());
        Ok(Self { tls: TlsConnector::from(Arc::new(tls)), trust })
    }

    pub(super) async fn follow(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolSnapshot>, wall: &dyn WallClock,
    ) -> Result<Option<PoolSnapshot>> {
        tokio::time::timeout(EXCHANGE_WITHIN, self.exchange(pool, target, current, wall)).await
            .map_err(|_| unavailable("Membership exchange timed out"))?
    }

    async fn exchange(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolSnapshot>, wall: &dyn WallClock,
    ) -> Result<Option<PoolSnapshot>> {
        let tcp = TcpStream::connect(target.record.addr()).await.map_err(unavailable)?;
        tcp.set_nodelay(true).map_err(unavailable)?;
        let name = ServerName::try_from("rtdb-peer").expect("valid peer name");
        let mut stream = self.tls.connect(name, tcp).await.map_err(unavailable)?;
        let connection = stream.get_ref().1;
        if connection.alpn_protocol() != Some(ALPN) { return Err(unavailable("Peer did not negotiate membership gossip")); }
        let chain = connection.peer_certificates().ok_or_else(|| unavailable("Peer certificate is missing"))?;
        let now_sys = wall.now().to_system_time().unwrap_or(std::time::UNIX_EPOCH);
        let peer = self.trust.verify(chain, now_sys, Usage::Server)?;
        if peer.scope.pool() != pool.as_str() || peer.node.to_string() != target.key.node.as_str()
            || target.record.writer_key() != Some(peer.key)
        {
            return Err(unavailable("Peer certificate does not match the advertised pool member"));
        }
        write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &current.map(|view| Version::from(&view.version))).await?;
        match read_frame(&mut stream, GOSSIP_PROTOCOL_ID).await? {
            MembershipReply::Unchanged if current.is_some_and(|view| view.refresh_by > wall.now().as_millis().max(0)) => Ok(None),
            MembershipReply::Changed { version, bytes } if (bytes as usize) <= MAXIMUM_SNAPSHOT_BYTES => {
                let tag = Tag::provider(version.entity_tag, version.generation)
                    .ok_or_else(|| unavailable("Membership tag is missing"))?;
                let mut body = vec![0; bytes as usize];
                stream.read_exact(&mut body).await.map_err(unavailable)?;
                let snapshot = PoolSnapshot::decode(tag, Bytes::from(body))?;
                if snapshot.refresh_by <= wall.now().as_millis().max(0)
                    || current.is_some_and(|view| snapshot.refresh_by <= view.refresh_by)
                {
                    return Err(unavailable("Peer membership is stale"));
                }
                Ok(Some(snapshot))
            }
            _ => Err(unavailable("Peer has no current membership version")),
        }
    }
}

pub(crate) async fn serve(membership: &Membership, pool: &Pool, mut stream: impl Transport, wall: &dyn WallClock) {
    let _ = tokio::time::timeout(EXCHANGE_WITHIN, async {
        let known: Option<Version> = read_frame(&mut stream, GOSSIP_PROTOCOL_ID).await?;
        let Some(view) = membership.pool(pool).filter(|view| view.refresh_by > wall.now().as_millis().max(0)) else {
            return write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unavailable).await;
        };
        let version = Version::from(&view.version);
        if known.as_ref() == Some(&version) {
            return write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unchanged).await;
        }
        let bytes = snapshot_size(view.encoded.len())?;
        write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Changed { version, bytes }).await?;
        stream.write_all(&view.encoded).await.map_err(unavailable)?;
        stream.flush().await.map_err(unavailable)
    }).await;
}

pub(super) fn snapshot_size(bytes: usize) -> Result<u32> {
    if bytes > MAXIMUM_SNAPSHOT_BYTES { return Err(unavailable("Membership snapshot exceeds the transfer limit")); }
    Ok(bytes as u32)
}

fn unavailable(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::new(AnomalyCategory::Unavailable, "rtdb.multi/membership-gossip", error.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_identity::{Certified, NodeIdentity, PoolAddress, NodeSubject};
    use rtdb_identity::local::LocalAuthority;
    use rtdb_testkit::memory_store::MemoryStore;
    use tokio::net::TcpListener;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        peer::{self, Handler, Request},
        records::{MemberRecord, MemberRole, PoolSnapshotRecord},
        registers::Registers,
    };

    struct GossipNode(Membership);

    #[async_trait::async_trait]
    impl Handler for GossipNode {
        fn pool_membership(&self) -> Option<&Membership> { Some(&self.0) }

        async fn handle(&self, _: Certified, _: Request, _: Box<dyn Transport>) {
            panic!("Membership traffic must stay outside the authenticated peer handler");
        }
    }

    #[tokio::test]
    async fn membership_gossips_changed_versions_to_a_keyless_client() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let pool = Pool::new("pool");
        let subject = NodeSubject { node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), scope: PoolAddress::new("cell", pool.as_str()).unwrap() };
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap();
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let now = wall.now().as_millis().max(0);
        let target_record = MemberRecord {
            node: rtdb_store::register::NodeId::new(identity.node().to_string()),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key_digest(),
                addr: listener.local_addr().unwrap().to_string(),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
                utilization: 0.0,
            },
            expires_at_millis: now + 60_000,
        };
        let target = Candidate::of(target_record.clone());
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let records = registers.control_records();
        let client = MembershipClient::new("cell", authority.trust()).unwrap();
        let members = std::iter::once(target_record.clone())
            .chain((0..512).map(|id| MemberRecord {
                node: rtdb_store::register::NodeId::new(format!("other-{id}")),
                ..target_record.clone()
            }))
            .collect();
        let snapshot = PoolSnapshotRecord { version: 1, updated_at_millis: now, refresh_by_millis: now + 30_000, members };
        let tag = records.put_snapshot(&pool, None, &snapshot).await.unwrap().applied().unwrap();
        let node = Arc::new(GossipNode(Membership::default()));
        node.0.refresh_authority(&registers, &pool).await.unwrap();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(peer::serve(listener, identity, Arc::clone(&wall), node.clone(), cancel.clone()));

        let first = client.follow(&pool, &target, None, wall.as_ref()).await.unwrap().unwrap();
        assert_eq!(first.version, tag);
        assert!(first.encoded.len() > 64 << 10);
        assert!(client.follow(&pool, &target, Some(&first), wall.as_ref()).await.unwrap().is_none());
        let next = PoolSnapshotRecord { version: 2, refresh_by_millis: snapshot.refresh_by_millis + 1, ..snapshot };
        let next_tag = records.put_snapshot(&pool, Some(&tag), &next).await.unwrap().applied().unwrap();
        node.0.refresh_authority(&registers, &pool).await.unwrap();
        let second = client.follow(&pool, &target, Some(&first), wall.as_ref()).await.unwrap().unwrap();
        assert_eq!(second.version, next_tag);
        assert!(client.follow(&Pool::new("wrong-pool"), &target, None, wall.as_ref()).await.is_err());
        node.0.replace(&pool, Some(&second), Some(first));
        assert!(client.follow(&pool, &target, Some(&second), wall.as_ref()).await.is_err());

        cancel.cancel();
        serving.await.unwrap().unwrap();
    }
}
