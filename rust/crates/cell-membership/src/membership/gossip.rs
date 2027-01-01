//! Membership gossip: a follower sends the summary and log versions it holds; a peer answers with its summary and the
//! log entries after the follower's version, or tells a follower older than its retained log to read the checkpoint
//! from storage. No exchange carries a whole membership.

use std::{sync::Arc, time::Duration};

use bytes::Bytes;
use bijection_effects::{Monotonic, WallClock};
use rtdb_net::{Network, read_stated, timeout};
use rtdb_identity::Trust;
use rtdb_identity_records::NodeSubject;
use rtdb_identity::network_caps::{GossipDial, GossipDialer, GossipServing, GossipTarget};
use rtdb_store::register::{Millis, Pool, Tag, Tagged};
use rtdb_value::error::{Anomaly, Result};
use serde::{Deserialize, Serialize};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};

use super::{Membership, PoolView};
use crate::{peer_protocol::{read_frame, write_frame}, rank::Candidate};
use rtdb_cell_registers::records::{ControlRecords, MembershipDelta, MembershipSummaryRecord};

#[path = "exchange_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod exchange_step;
use exchange_step as step;
#[path = "gossip_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod gossip_step;
use gossip_step::{Answer, answer, stated_bodies};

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

pub struct MembershipClient(GossipDialer);

impl MembershipClient {
    /// `own` is the process that asks. A member of its own pool under another storage domain is not listened to.
    pub fn new(network: Arc<dyn Network>, own: NodeSubject, trust: Trust, wall: &Arc<dyn WallClock>) -> Result<Self> {
        GossipDialer::bind(GossipDial { own, trust, within: EXCHANGE_WITHIN }, network, Arc::clone(wall)).map(Self)
    }

    pub(super) fn monotonic(&self) -> &dyn Monotonic { self.0.monotonic() }

    pub(super) async fn follow(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolView>, wall: &dyn WallClock,
    ) -> Result<Followed> {
        timeout(self.0.monotonic(), EXCHANGE_WITHIN, self.exchange(pool, target, current, wall)).await
            .ok_or_else(|| unavailable("Membership exchange timed out"))?
    }

    async fn exchange(
        &self, pool: &Pool, target: &Candidate, current: Option<&PoolView>, wall: &dyn WallClock,
    ) -> Result<Followed> {
        let key = target.record.writer_key().ok_or_else(|| unavailable("The advertised gossip member has no writer key"))?;
        let mut channel = self.0.open(GossipTarget {
            pool: pool.as_str(), node: target.key.node.as_str(), address: target.record.addr(), key,
        }).await?;
        let stream = channel.io();
        let now = step::exchange_time(wall.now().as_millis());
        let held = current.map(|view| Held { summary: view.version, through: view.through() });
        write_frame(stream, GOSSIP_PROTOCOL_ID, &held).await?;
        let (version, summary, log) = match read_frame(stream, GOSSIP_PROTOCOL_ID).await? {
            MembershipReply::Unchanged if step::unchanged_view(current.map(PoolView::refresh_by), now) => {
                channel.check_live()?;
                return Ok(Followed::Unchanged);
            }
            reply => bodies_of(reply)?,
        };
        let tag = peer_tag(pool, version)?;
        let summary = read_summary(stream, summary, current, now).await?;
        let followed = receive_view(stream, current, tag, summary, log).await?;
        channel.check_live()?;
        Ok(followed)
    }
}

async fn receive_view(
    stream: &mut (impl AsyncRead + Unpin), current: Option<&PoolView>, tag: Tag, summary: MembershipSummaryRecord, log: Option<u32>,
) -> Result<Followed> {
    match (current, log) {
        (Some(view), Some(bytes)) => {
            let deltas = read_deltas(stream, bytes, view.through()).await?;
            Ok(Followed::Advanced(view.advanced(tag, summary, deltas)?))
        }
        (None, _) | (Some(_), None) => Ok(Followed::Behind(Tagged { value: summary, tag })),
    }
}

/// The tag of the peer's summary, and the lengths of the bodies that follow the reply: the summary, then any log entries.
fn bodies_of(reply: MembershipReply) -> Result<(String, u32, Option<u32>)> {
    match reply {
        MembershipReply::Advanced { version, summary, log } => Ok((version, summary, Some(log))),
        MembershipReply::Behind { version, summary } => Ok((version, summary, None)),
        MembershipReply::Unavailable | MembershipReply::Unchanged => Err(unavailable("Peer has no current membership version")),
    }
}

fn peer_tag(pool: &Pool, version: String) -> Result<Tag> {
    if !step::tells_tag(version.len()) { return Err(unavailable("Membership tag is missing")); }
    Ok(Tag::told_by_peer(&ControlRecords::membership_summary_key(pool)?, version))
}

/// The peer's summary, refused unless it is fresh at `now` and newer than the one that the follower holds.
async fn read_summary(
    stream: &mut (impl AsyncRead + Unpin), bytes: u32, current: Option<&PoolView>, now: Millis,
) -> Result<MembershipSummaryRecord> {
    let summary = ControlRecords::decode_summary(&read_body(stream, bytes).await?)?;
    if summary.refresh_by_millis <= now || current.is_some_and(|view| summary.version <= view.version) {
        return Err(unavailable("Peer membership is stale"));
    }
    Ok(summary)
}

/// The peer's log entries, refused unless they go on from the version `through`.
async fn read_deltas(stream: &mut (impl AsyncRead + Unpin), bytes: u32, through: u64) -> Result<Vec<MembershipDelta>> {
    let deltas = ControlRecords::decode_deltas(&read_body(stream, bytes).await?)?;
    if !step::follows_held(deltas.first().map(|delta| delta.version), through) {
        return Err(unavailable("Peer log does not follow the held membership"));
    }
    Ok(deltas)
}

async fn read_body(stream: &mut (impl AsyncRead + Unpin), bytes: u32) -> Result<Bytes> {
    if !step::takes_body(bytes, MAXIMUM_EXCHANGE_BYTES) { return Err(unavailable("Membership exchange exceeds the transfer limit")); }
    read_stated(stream, bytes, MAXIMUM_EXCHANGE_BYTES).await.map(Bytes::from).map_err(unavailable)
}

pub async fn serve_gossip(membership: &Membership, pool: &Pool, mut channel: GossipServing, wall: &dyn WallClock, monotonic: &dyn Monotonic) {
    let _ = timeout(monotonic, EXCHANGE_WITHIN, answer_follower(membership, pool, channel.io(), wall)).await;
}

async fn answer_follower(
    membership: &Membership, pool: &Pool, stream: &mut (impl AsyncRead + AsyncWrite + Unpin), wall: &dyn WallClock,
) -> Result<()> {
    let held: Option<Held> = read_frame(stream, GOSSIP_PROTOCOL_ID).await?;
    let view = membership.pool(pool);
    let fresh = view.as_ref().is_some_and(|view| view.is_fresh(step::exchange_time(wall.now().as_millis())));
    let holds = view.as_ref().is_some_and(|view| step::holds_summary(held.as_ref().map(|held| held.summary), view.version));
    match answer(view, fresh, holds) {
        Answer::Unavailable => write_frame(stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unavailable).await,
        Answer::Unchanged => write_frame(stream, GOSSIP_PROTOCOL_ID, &MembershipReply::Unchanged).await,
        Answer::Bodies(view) => send_bodies(stream, &view, held).await,
    }
}

/// The summary of `view`, and the log entries after the version that the follower holds if `view` retains them.
async fn send_bodies(stream: &mut (impl AsyncWrite + Unpin), view: &PoolView, held: Option<Held>) -> Result<()> {
    let summary = ControlRecords::encode_summary(&view.summary)?;
    let log = match held.and_then(|held| view.log.since(held.through)) {
        Some(deltas) => Some(ControlRecords::encode_deltas(&deltas)?),
        None => None,
    };
    let reply = reply_with(view.tag.wire().to_owned(), &summary, log.as_ref())?;
    write_frame(stream, GOSSIP_PROTOCOL_ID, &reply).await?;
    write_bodies(stream, &summary, log.as_ref()).await
}

/// The reply that states the bodies to follow it.
fn reply_with(version: String, summary: &Bytes, log: Option<&Bytes>) -> Result<MembershipReply> {
    let (summary, log) = stated_bodies(summary.len(), log.map(Bytes::len), MAXIMUM_EXCHANGE_BYTES)
        .ok_or_else(|| unavailable("Membership exchange exceeds the transfer limit"))?;
    Ok(match log {
        Some(log) => MembershipReply::Advanced { version, summary, log },
        None => MembershipReply::Behind { version, summary },
    })
}

async fn write_bodies(stream: &mut (impl AsyncWrite + Unpin), summary: &Bytes, log: Option<&Bytes>) -> Result<()> {
    stream.write_all(summary).await.map_err(unavailable)?;
    if let Some(log) = log {
        stream.write_all(log).await.map_err(unavailable)?;
    }
    stream.flush().await.map_err(unavailable)
}

fn unavailable(error: impl std::fmt::Display) -> Anomaly {
    Anomaly::from_code(rtdb_cell_registers::errors::MEMBERSHIP_GOSSIP, error.to_string())
}

#[cfg(test)]
mod tests {
    use rtdb_identity::NodeIdentity;
    use rtdb_identity_records::{NodeSubject, PoolAddress};
    use rtdb_identity::local::LocalAuthority;
    use rtdb_identity::network_caps::GossipListener;
    use rtdb_net::{BoundListener, listen::{AcceptConfig, AcceptMetrics, ListenerMode, Listening}, tls::Acceptance};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::membership::COMPACT_EVERY;
    use rtdb_cell_registers::{records::{MemberRecord, MemberRole}, registers::Registers};

    async fn listen(
        listener: Box<dyn BoundListener>, monotonic: Arc<dyn Monotonic>, identity: NodeIdentity,
        wall: Arc<dyn WallClock>, membership: Arc<Membership>, cancel: CancellationToken,
    ) -> Result<()> {
        let gossip = GossipListener::bind(&identity)?;
        let mode = ListenerMode::Tls { acceptance: Acceptance::Tls(gossip.config().clone()), alpn_protocols: Vec::new() };
        let pool = Pool::new(identity.scope().pool());
        Listening::new(listener, mode, AcceptConfig::default(), Arc::new(AcceptMetrics::default()), monotonic.clone(), cancel)
            .run(move |stream| {
                let (gossip, membership, pool, wall, monotonic) =
                    (gossip.clone(), membership.clone(), pool.clone(), wall.clone(), monotonic.clone());
                async move {
                    let channel = gossip.accept(stream).unwrap();
                    serve_gossip(&membership, &pool, channel, wall.as_ref(), monotonic.as_ref()).await;
                }
            }, |_| async {}).await
    }

    async fn advertise(registers: &Registers, pool: &Pool, record: &MemberRecord) {
        let records = registers.control_records();
        records.members().create(&records.member_key(pool, &record.node).unwrap(), record).await.unwrap().applied().unwrap();
    }

    async fn publish(node: &Membership, registers: &Registers, pool: &Pool, wall: &dyn WallClock) {
        let current = node.pool(pool);
        node.publish(registers, pool, current.as_deref(), None, wall, rtdb_effects::system::monotonic().as_ref(), Duration::from_secs(10)).await.unwrap();
    }

    #[tokio::test]
    async fn membership_gossips_log_entries_not_the_membership_to_a_keyless_client() {
        let wall = rtdb_effects::system::wall();
        let authority = LocalAuthority::new(rtdb_effects::system::entropy().as_ref(), Arc::clone(&wall), Duration::from_secs(60), rtdb_identity::UrnSubjectCodec::rtdb()).unwrap();
        let pool = Pool::new("pool");
        let subject = NodeSubject::member(rtdb_domain::names::NodeId::new(uuid::Uuid::from_u128(99)).unwrap(), PoolAddress::new("cell", pool.as_str()).unwrap());
        let identity = NodeIdentity::obtain(rtdb_effects::system::entropy().as_ref(), &authority.caller(subject), authority.trust(), wall.now().to_system_time().unwrap()).await.unwrap();
        let network = Arc::new(rtdb_net::MemoryNetwork::new(rtdb_effects::system::monotonic()));
        let listener = network.bind(rtdb_net::NetAddress::memory("node.test:7000")).await.unwrap();
        let now = wall.now().as_millis().max(0);
        let target_record = MemberRecord {
            node: rtdb_store::register::NodeId::new(identity.node().to_string()),
            instance: Default::default(),
            revision: None,
            zone: "a".into(),
            role: MemberRole::Node {
                writer_key: identity.key_digest(),
                addr: "node.test:7000".to_owned(),
                client: None,
                serves_cache: false,
                cache: None,
                schemas: Default::default(),
                draining: false,
            },
            expires_at_millis: now + 60_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let target = Candidate::of(target_record.clone());
        let registers = Registers::in_memory();
        let client = MembershipClient::new(network.clone(), identity.certified().subject(), authority.trust(), &wall).unwrap();
        advertise(&registers, &pool, &target_record).await;
        for id in 0..512 {
            let other = MemberRecord { node: rtdb_store::register::NodeId::new(format!("other-{id}")), ..target_record.clone() };
            advertise(&registers, &pool, &other).await;
        }
        let node = Arc::new(Membership::default());
        publish(&node, &registers, &pool, wall.as_ref()).await;
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(listen(listener, network.monotonic().clone(), identity.clone(), Arc::clone(&wall), node.clone(), cancel.clone()));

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
        assert_eq!((second.version, second.through()), (node.pool(&pool).unwrap().version, 2));
        assert_eq!(second.log.since(1).unwrap()[0].changes, vec![rtdb_cell_registers::records::MemberChange::Advertised(joined.advert())]);
        assert_eq!(second.records().len(), 514);

        assert!(client.follow(&Pool::new("wrong-pool"), &target, None, wall.as_ref()).await.is_err());
        let mut wrong_key = target_record.clone();
        let MemberRole::Node { writer_key, .. } = &mut wrong_key.role else { unreachable!() };
        writer_key[0] ^= 1;
        let wrong_key = Candidate::of(wrong_key);
        assert!(client.follow(&pool, &wrong_key, None, wall.as_ref()).await.is_err());
        let wrong_node = Candidate::of(MemberRecord {
            node: rtdb_store::register::NodeId::new("different"), ..target_record
        });
        assert!(client.follow(&pool, &wrong_node, None, wall.as_ref()).await.is_err());
        cancel.cancel();
        serving.await.unwrap().unwrap();

        let stale = Arc::new(Membership::default());
        stale.replace(&pool, None, Some(PoolView::new(
            first.tag.clone(), MembershipSummaryRecord::clone(&first.summary), first.adverts.clone(), first.log.clone(),
        ).unwrap()));
        let listener = network.bind(rtdb_net::NetAddress::memory("node.test:7000")).await.unwrap();
        let cancel = CancellationToken::new();
        let serving = tokio::spawn(listen(listener, network.monotonic().clone(), identity, Arc::clone(&wall), stale, cancel.clone()));
        let error = client.follow(&pool, &target, Some(&second), wall.as_ref()).await.err().unwrap();
        assert_eq!(error.code, rtdb_cell_registers::errors::MEMBERSHIP_GOSSIP);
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
            revision: None,
            zone: "a".into(),
            role: MemberRole::Worker {
                addr: "[::1]:7000".into(), serves_cache: false, cache: None,
                schemas: Default::default(), draining: false,
            },
            expires_at_millis: now + 600_000,
            utilization: 0.0,
            writer_append_capacity: None,
            placement_load: None,
            evidence: None,
        };
        let node = Membership::default();
        advertise(&registers, &pool, &record(0)).await;
        publish(&node, &registers, &pool, wall.as_ref()).await;
        let old = node.pool(&pool).unwrap();
        for index in 1..=2 * COMPACT_EVERY {
            advertise(&registers, &pool, &record(index)).await;
            publish(&node, &registers, &pool, wall.as_ref()).await;
        }
        let served = node.pool(&pool).unwrap();
        assert_eq!(served.through(), 2 * COMPACT_EVERY + 1);
        assert!(served.log.since(old.through()).is_none(), "the old version is below the retained log");
        assert!(served.log.since(served.through() - COMPACT_EVERY).is_some(), "a recent version catches up from the log");
        let reloaded = Membership::load(&registers.control_records(), &pool, Some(old.as_ref()), Tagged {
            value: MembershipSummaryRecord::clone(&served.summary), tag: served.tag.clone(),
        }).await.unwrap();
        assert_eq!(reloaded.records(), served.records());
    }
}
