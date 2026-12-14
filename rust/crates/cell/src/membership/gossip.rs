//! Membership gossip: a follower sends the summary and log versions it holds; a peer answers with its summary and the
//! log entries after the follower's version, or tells a follower older than its retained log to read the checkpoint
//! from storage. No exchange carries a whole membership.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use rtdb_effects::{Monotonic, WallClock};
use rtdb_net::{NetStream, Network, dial_name, timeout};
use rtdb_identity::{Trust, Usage, PeerPolicy};
use rtdb_blob::Tag;
use rtdb_store::register::{Pool, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use rustls::{ClientConfig, pki_types::ServerName};

use super::{Membership, PoolView};
use crate::{
    peer_protocol::{read_frame, write_frame},
    rank::Candidate,
    records::{ControlRecords, MembershipSummaryRecord},
};

pub(crate) const ALPN: &[u8] = b"rtdb-membership/4";
const GOSSIP_PROTOCOL_ID: &str = "rtdb.peer.gossip.v4";
const EXCHANGE_WITHIN: Duration = Duration::from_secs(2);
/// Most bytes one body of an exchange (the summary, or the log entries) may carry.
const MAXIMUM_EXCHANGE_BYTES: usize = 16 << 20;

/// What a follower holds: its summary's publish version and the log version its membership stands at.
#[derive(Debug, PartialEq, Eq, Serialize, Deserialize)]
struct Held {
    summary: u64,
    through: u64,
}

#[derive(Serialize, Deserialize)]
enum MembershipReply {
    Unavailable,
    Unchanged,
    /// The peer's summary (`summary` bytes) follows, then the log entries after the follower's version (`log` bytes).
    Advanced { version: String, summary: u32, log: u32 },
    /// The peer's summary (`summary` bytes) follows; the peer no longer retains the log after the follower's version.
    Behind { version: String, summary: u32 },
}

/// What one exchange taught a follower.
pub(super) enum Followed {
    /// The follower holds the peer's version.
    Unchanged,
    /// The follower's view, advanced by the peer's log entries to the peer's summary.
    Advanced(PoolView),
    /// The peer's summary, which the follower must reach through storage.
    Behind(Tagged<MembershipSummaryRecord>),
}

pub struct MembershipClient {
    network: Arc<dyn Network>,
    tls: Arc<ClientConfig>,
    trust: Trust,
}

impl MembershipClient {
    pub fn new(network: Arc<dyn Network>, cell: &str, trust: Trust) -> Result<Self> {
        let mut tls = trust.server_client_config(PeerPolicy::Cell(rtdb_value::names::CellName::try_from(cell.to_owned())?))?;
        tls.alpn_protocols.push(ALPN.to_vec());
        Ok(Self { network, tls: Arc::new(tls), trust })
    }

    pub(super) async fn follow(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolView>, wall: &dyn WallClock,
    ) -> Result<Followed> {
        timeout(self.network.monotonic().as_ref(), EXCHANGE_WITHIN, self.exchange(pool, target, current, wall)).await
            .ok_or_else(|| unavailable("Membership exchange timed out"))?
    }

    async fn exchange(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolView>, wall: &dyn WallClock,
    ) -> Result<Followed> {
        let stream = dial_name(self.network.as_ref(), target.record.addr(), EXCHANGE_WITHIN).await?;
        let name = ServerName::try_from("rtdb-peer").expect("valid peer name");
        let mut stream = stream.secure_client(name, self.tls.clone(), EXCHANGE_WITHIN).await.map_err(unavailable)?;
        if stream.alpn_protocol() != Some(ALPN) { return Err(unavailable("Peer did not negotiate membership gossip")); }
        let chain = stream.peer_chain().ok_or_else(|| unavailable("Peer certificate is missing"))?;
        let now = wall.now().as_millis().max(0);
        let peer = self.trust.verify(chain, wall.now().to_system_time().unwrap_or(std::time::UNIX_EPOCH), Usage::Server)?;
        if peer.scope.pool() != pool.as_str() || peer.node.to_string() != target.key.node.as_str()
            || target.record.writer_key() != Some(peer.key)
        {
            return Err(unavailable("Peer certificate does not match the advertised pool member"));
        }
        let held = current.map(|view| Held { summary: view.version, through: view.through() });
        write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &held).await?;
        let (version, summary, log) = match read_frame(&mut stream, GOSSIP_PROTOCOL_ID).await? {
            MembershipReply::Unchanged if current.is_some_and(|view| view.refresh_by() > now) => return Ok(Followed::Unchanged),
            MembershipReply::Advanced { version, summary, log } => (version, summary, Some(log)),
            MembershipReply::Behind { version, summary } => (version, summary, None),
            _ => return Err(unavailable("Peer has no current membership version")),
        };
        if version.is_empty() {
            return Err(unavailable("Membership tag is missing"));
        }
        let tag = Tag(version);
        let summary = ControlRecords::decode_summary(&read_body(&mut stream, summary).await?)?;
        if summary.refresh_by_millis <= now || current.is_some_and(|view| summary.version <= view.version) {
            return Err(unavailable("Peer membership is stale"));
        }
        match (current, log) {
            (Some(view), Some(log)) => {
                let deltas = ControlRecords::decode_deltas(&read_body(&mut stream, log).await?)?;
                if deltas.first().is_some_and(|delta| delta.version != view.through() + 1) {
                    return Err(unavailable("Peer log does not follow the held membership"));
                }
                Ok(Followed::Advanced(view.advanced(tag, summary, deltas)?))
            }
            _ => Ok(Followed::Behind(Tagged { value: summary, tag })),
        }
    }
}

async fn read_body(stream: &mut (impl tokio::io::AsyncRead + Unpin), bytes: u32) -> Result<Bytes> {
    if bytes as usize > MAXIMUM_EXCHANGE_BYTES { return Err(unavailable("Membership exchange exceeds the transfer limit")); }
    let mut body = vec![0; bytes as usize];
    stream.read_exact(&mut body).await.map_err(unavailable)?;
    Ok(Bytes::from(body))
}

pub(crate) async fn serve(membership: &Membership, pool: &Pool, mut stream: NetStream, wall: &dyn WallClock, monotonic: &dyn Monotonic) {
    let _ = timeout(monotonic, EXCHANGE_WITHIN, async {
        let held: Option<Held> = read_frame(&mut stream, GOSSIP_PROTOCOL_ID).await?;
        let Some(view) = membership.pool(pool).filter(|view| view.refresh_by() > wall.now().as_millis().max(0)) else {
            return write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unavailable).await;
        };
        if held.as_ref().is_some_and(|held| held.summary == view.version) {
            return write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unchanged).await;
        }
        let version = view.tag.0.clone();
        let summary = ControlRecords::encode_summary(&view.summary)?;
        let log = match held.and_then(|held| view.log.since(held.through)) {
            Some(deltas) => Some(ControlRecords::encode_deltas(&deltas)?),
            None => None,
        };
        let summary_bytes = body_size(summary.len())?;
        let reply = match &log {
            Some(log) => MembershipReply::Advanced { version, summary: summary_bytes, log: body_size(log.len())? },
            None => MembershipReply::Behind { version, summary: summary_bytes },
        };
        write_frame(&mut stream, GOSSIP_PROTOCOL_ID, &reply).await?;
        stream.write_all(&summary).await.map_err(unavailable)?;
        if let Some(log) = log {
            stream.write_all(&log).await.map_err(unavailable)?;
        }
        stream.flush().await.map_err(unavailable)
    }).await;
}

fn body_size(bytes: usize) -> Result<u32> {
    if bytes > MAXIMUM_EXCHANGE_BYTES { return Err(unavailable("Membership exchange exceeds the transfer limit")); }
    Ok(bytes as u32)
}

fn unavailable(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(crate::errors::MEMBERSHIP_GOSSIP, error.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_identity::{Certified, NodeIdentity, PoolAddress, NodeSubject};
    use rtdb_identity::local::LocalAuthority;
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::{
        membership::COMPACT_EVERY,
        peer::{self, Handler, Request},
        records::{MemberRecord, MemberRole},
        registers::Registers,
    };

    struct GossipNode(Membership);

    #[async_trait::async_trait]
    impl Handler for GossipNode {
        fn pool_membership(&self) -> Option<&Membership> { Some(&self.0) }

        async fn handle(&self, _: Certified, _: Request, _: NetStream) {
            panic!("Membership traffic must stay outside the authenticated peer handler");
        }
    }

    async fn advertise(registers: &Registers, pool: &Pool, record: &MemberRecord) {
        let records = registers.control_records();
        records.members().create(&records.member_key(pool, &record.node).unwrap(), record).await.unwrap().applied().unwrap();
    }

    async fn publish(node: &GossipNode, registers: &Registers, pool: &Pool, wall: &dyn WallClock) {
        let current = node.0.pool(pool);
        node.0.publish(registers, pool, current.as_deref(), None, wall, Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn membership_gossips_log_entries_not_the_membership_to_a_keyless_client() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let pool = Pool::new("pool");
        let subject = NodeSubject { node: rtdb_value::names::NodeId::new(uuid::Uuid::new_v4()).unwrap(), scope: PoolAddress::new("cell", pool.as_str()).unwrap(), role: rtdb_identity::PoolRole::Member };
        let identity = NodeIdentity::obtain(&authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap();
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::memory("node.test:7000")).await.unwrap();
        let now = wall.now().as_millis().max(0);
        let target_record = MemberRecord {
            node: rtdb_store::register::NodeId::new(identity.node().to_string()),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key_digest(),
                addr: "node.test:7000".to_owned(),
                peer_cache: None,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: now + 60_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let target = Candidate::of(target_record.clone());
        let registers = Registers::in_memory();
        let client = MembershipClient::new(network.clone(), "cell", authority.trust()).unwrap();
        advertise(&registers, &pool, &target_record).await;
        for id in 0..512 {
            let other = MemberRecord { node: rtdb_store::register::NodeId::new(format!("other-{id}")), ..target_record.clone() };
            advertise(&registers, &pool, &other).await;
        }
        let node = Arc::new(GossipNode(Membership::default()));
        publish(&node, &registers, &pool, wall.as_ref()).await;
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(peer::serve(listener, network.monotonic().clone(), identity.clone(), Arc::clone(&wall), node.clone(), cancel.clone()));

        let Followed::Behind(summary) = client.follow(&pool, &target, None, wall.as_ref()).await.unwrap() else {
            panic!("a follower without a view reads the checkpoint from storage");
        };
        assert_eq!(summary.value.through, 1);
        assert_eq!(summary.value.leases.len(), 513);
        let first = Membership::load(&registers.control_records(), &pool, None, summary).await.unwrap();
        assert_eq!(first.records().len(), 513);
        assert!(matches!(client.follow(&pool, &target, Some(&first), wall.as_ref()).await.unwrap(), Followed::Unchanged));

        let joined = MemberRecord { node: rtdb_store::register::NodeId::new("joined"), ..target_record.clone() };
        advertise(&registers, &pool, &joined).await;
        publish(&node, &registers, &pool, wall.as_ref()).await;
        let Followed::Advanced(second) = client.follow(&pool, &target, Some(&first), wall.as_ref()).await.unwrap() else {
            panic!("a follower within the peer's retained log advances by its entries");
        };
        assert_eq!((second.version, second.through()), (node.0.pool(&pool).unwrap().version, 2));
        assert_eq!(second.log.since(1).unwrap()[0].changes, vec![crate::records::MemberChange::Advertised(joined.advert())]);
        assert_eq!(second.records().len(), 514);

        assert!(client.follow(&Pool::new("wrong-pool"), &target, None, wall.as_ref()).await.is_err());
        cancel.cancel();
        serving.await.unwrap().unwrap();

        let stale = Arc::new(GossipNode(Membership::default()));
        stale.0.replace(&pool, None, Some(PoolView::new(
            first.tag.clone(), MembershipSummaryRecord::clone(&first.summary), first.adverts.clone(), first.log.clone(),
        ).unwrap()));
        let listener = network.bind(rtdb_net::NetAddress::memory("node.test:7000")).await.unwrap();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(peer::serve(listener, network.monotonic().clone(), identity, Arc::clone(&wall), stale, cancel.clone()));
        let error = client.follow(&pool, &target, Some(&second), wall.as_ref()).await.err().unwrap();
        assert_eq!(error.code, crate::errors::MEMBERSHIP_GOSSIP);
        assert_eq!(error.message.as_deref(), Some("Peer membership is stale"));

        cancel.cancel();
        serving.await.unwrap().unwrap();
    }

    #[tokio::test]
    async fn a_follower_older_than_the_retained_log_is_sent_to_the_checkpoint() {
        let wall = rtdb_effects::system::wall();
        let pool = Pool::new("pool");
        let registers = Registers::in_memory();
        let now = wall.now().as_millis().max(0);
        let record = |index: u64| MemberRecord {
            node: rtdb_store::register::NodeId::new(format!("member-{index}")),
            instance: Default::default(),
            zone: "a".into(),
            role: MemberRole::Worker {
                addr: "[::1]:7000".into(), peer_cache: None, cache: None,
                schemas: Default::default(), draining: false,
            },
            expires_at_millis: now + 600_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
        };
        let node = GossipNode(Membership::default());
        advertise(&registers, &pool, &record(0)).await;
        publish(&node, &registers, &pool, wall.as_ref()).await;
        let old = node.0.pool(&pool).unwrap();
        for index in 1..=2 * COMPACT_EVERY {
            advertise(&registers, &pool, &record(index)).await;
            publish(&node, &registers, &pool, wall.as_ref()).await;
        }
        let served = node.0.pool(&pool).unwrap();
        assert_eq!(served.through(), 2 * COMPACT_EVERY + 1);
        assert!(served.log.since(old.through()).is_none(), "the old version is below the retained log");
        assert!(served.log.since(served.through() - COMPACT_EVERY).is_some(), "a recent version catches up from the log");
        let reloaded = Membership::load(&registers.control_records(), &pool, Some(old.as_ref()), Tagged {
            value: MembershipSummaryRecord::clone(&served.summary), tag: served.tag.clone(),
        }).await.unwrap();
        assert_eq!(reloaded.records(), served.records());
    }
}
