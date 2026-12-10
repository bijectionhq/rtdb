use std::{cmp::Reverse, net::SocketAddr, sync::Arc, time::Duration};

use logkeeper_contract::KeyDigest;
use rtdb_identity::{NodeIdentity, Standing};
use rtdb_store::register::{Db, Pool};
use {rtdb_value::{coord::DatabaseId, error::{Anomaly, Result}}, rtdb_effects::WallClock};
use tokio_util::sync::CancellationToken;

use crate::{decide::{Outcome, Place}, peer::{self, Answer, Dialer, NodeRef, Request, Verdict}};

use super::{NodePresence, residency::{InUse, Residency, WakeKind, not_held}};

const TAKEOVER_WITHIN: Duration = Duration::from_secs(30);
/// How long a read waits for a follower to accept its relay before it tries the next one.
const FOLLOWER_DIAL_WITHIN: Duration = Duration::from_secs(2);
/// How many of a database's placed followers a read tries before this node serves it itself.
const FOLLOWER_TRIES: usize = 2;

pub enum AdapterOrigin {
    Client { proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr> },
    Relay,
}

pub enum AdapterWriter {
    Local { catalog: String, hold: InUse },
    Peer(rtdb_net::NetStream),
}

pub struct Mover {
    wall: Arc<dyn WallClock>,
    residency: Arc<Residency>,
    presence: Arc<NodePresence>,
    dialer: Dialer,
    /// Dials the followers reads are relayed to.
    followers: Dialer,
    pace: Duration,
    exit: CancellationToken,
}

impl Mover {
    pub(super) fn new(
        network: Arc<dyn rtdb_net::Network>, identity: NodeIdentity, wall: Arc<dyn WallClock>, residency: Arc<Residency>,
        presence: Arc<NodePresence>, drain_per_second: u32, exit: CancellationToken,
    ) -> Result<Self> {
        Ok(Self {
            residency, presence, exit,
            followers: Dialer::new(network.clone(), identity.clone(), FOLLOWER_DIAL_WITHIN, Arc::clone(&wall))?,
            dialer: Dialer::new(network, identity, TAKEOVER_WITHIN, Arc::clone(&wall))?,
            wall,
            pace: Duration::from_secs(1) / drain_per_second.max(1),
        })
    }

    /// The node that writes `db_id` now, if another node does and it advertises an address: where a shard writer of its
    /// database dials home (SHARD-v2 R4). `None` where no node holds it; the dial is asked again, never routed to wake it.
    pub async fn home_route(&self, db_id: DatabaseId) -> Result<Option<NodeRef>> {
        let Some(writer) = self.residency.remote_writer(Db(db_id.uuid())).await? else { return Ok(None) };
        Ok(self.presence.node_of(writer).await)
    }

    pub async fn adapter_writer(
        &self, db_id: DatabaseId, origin: AdapterOrigin, wake: Option<WakeKind>,
    ) -> Result<AdapterWriter> {
        let unavailable = || match wake {
            Some(_) => not_held(),
            None => rtdb_writer::adapter_submit::not_seat(),
        };
        let local = || Ok::<_, Anomaly>(self.residency.use_holding_for(db_id, wake.unwrap_or(WakeKind::Demand))?.map(|hold| AdapterWriter::Local {
            catalog: peer::catalog_name(db_id),
            hold,
        }));
        if let Some(target) = local()? { return Ok(target); }
        let AdapterOrigin::Client { proof, remote } = origin else { return Err(unavailable()); };
        let verdict = if let Some(writer) = self.residency.remote_writer(Db(db_id.uuid())).await?
            && let Some(to) = self.presence.node_of(writer).await
        {
            Verdict::Redirect { to: Some(to) }
        } else if let Some(wake) = wake {
            self.residency.wake(db_id, wake).await?
        } else {
            return Err(unavailable());
        };
        match verdict {
            Verdict::Accept { .. } => local()?.ok_or_else(unavailable),
            Verdict::Redirect { to: Some(NodeRef { node, addr: Some(addr) }) } => {
                let stream = self.dialer.open_adapter(&addr, &node, rtdb_identity::PoolRole::Member, proof, remote).await?;
                Ok(AdapterWriter::Peer(stream))
            }
            Verdict::Gone => Err(Anomaly::gone("The database no longer serves in this pool")),
            Verdict::Moved { pool, route_generation } => Err(Anomaly::moved(pool.as_str(), route_generation.0)),
            _ => Err(unavailable()),
        }
    }

    /// The peer relay to a follower the pool places `db_id`'s reads on, best placed first: a live, undrained follower
    /// of this pool, certified as a follower, that accepts the relay. `None` when the pool's view names no follower or none accepts; this node
    /// then serves the read from its own followed handle.
    pub async fn read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
    ) -> Option<rtdb_net::NetStream> {
        self.dial_read_follower(db_id, proof, remote, FOLLOWER_TRIES, 0).await
    }

    /// Rotates traffic within the demand-sized rendezvous prefix for a certified read.
    pub async fn certified_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: std::num::NonZeroU32, ticket: u64,
    ) -> Result<rtdb_net::NetStream> {
        self.dial_read_follower(db_id, proof, remote, width.get() as usize, ticket).await
            .ok_or_else(|| Anomaly::from_code(rtdb_writer::errors::FOLLOWER_UNAVAILABLE, "No placed follower accepted the certified read"))
    }

    async fn dial_read_follower(
        &self, db_id: DatabaseId, proof: rtdb_crypto::ConnectionProof, remote: Option<SocketAddr>,
        width: usize, ticket: u64,
    ) -> Option<rtdb_net::NetStream> {
        let view = self.presence.membership().pool(self.residency.seats().pool())?;
        let now = crate::wall_millis(self.wall.as_ref());
        let mut placed = view.followers(&Db(db_id.uuid()).to_string(), now, None);
        placed.truncate(width);
        if !placed.is_empty() {
            let first = (ticket % placed.len() as u64) as usize;
            placed.rotate_left(first);
        }
        for candidate in placed {
            let follower = candidate.key.node.as_str();
            match self.followers.open_adapter(candidate.record.addr(), follower, rtdb_identity::PoolRole::Follower, proof, remote).await {
                Ok(stream) => return Some(stream),
                Err(error) => tracing::warn!(%db_id, follower, code = %error.code.name, "A follower did not accept a relayed read"),
            }
        }
        None
    }

    pub async fn move_to(&self, db_id: DatabaseId, node: &str) -> Result<()> {
        let (key, addr) = self.presence.member_named(node).await.ok_or_else(|| {
            Anomaly::from_code(crate::errors::MOVE_TO, format!("{node} advertises no member record"))
        })?;
        self.hand_over(db_id, key, &addr).await
    }

    pub(crate) async fn record_source_lease_release(&self, db: Db, generation: u64) -> Result<()> {
        let seats = self.residency.seats();
        let writer = match seats.locate(db).await? {
            Some((_, Place::Here)) => return seats.record_source_lease_release(db, generation).await,
            Some((_, Place::Writer(writer))) => writer,
            Some((_, Place::Parked { .. } | Place::Ended { .. })) | None => return Ok(()),
        };
        let node = self.presence.node_of(writer).await.ok_or_else(not_held)?;
        let addr = node.addr.as_deref().ok_or_else(not_held)?;
        let request = Request::SourceLeaseReleased { db_id: db.0.into(), generation };
        let (answer, peer) = self.dialer.request(addr, &request).await?;
        if peer.key != writer || !peer.scope.same_pool(&self.dialer.identity().scope())
            || peer.role != rtdb_identity::PoolRole::Member
        {
            return Err(peer::unauthenticated());
        }
        match answer {
            Answer::Done => Ok(()),
            Answer::Refused(error) => Err(error),
            _ => Err(peer::unauthenticated()),
        }
    }

    /// Tries the member's current pool. Each peer checks the durable family erase before taking a turn.
    pub(crate) async fn resolve_family_in_pool(
        &self, pool: &Pool, member: Db, issuer: Db, position: u64,
    ) -> Result<()> {
        let pending = || Anomaly::from_code(rtdb_writer::errors::FAMILY_ERASE_UNRESOLVED,
            "The member's pool has not resolved the family erase");
        let membership = self.presence.membership();
        if pool != self.residency.seats().pool() {
            membership.refresh_authority(self.residency.seats().registers(), pool).await?;
        }
        let view = membership.pool(pool).ok_or_else(pending)?;
        let request = Request::ResolveFamily { member: member.0.into(), issuer: issuer.0.into(), position };
        let mut failure = pending();
        let now = crate::wall_millis(self.wall.as_ref());
        for candidate in view.rank(&member.to_string(), now, None) {
            if &candidate.key.node == self.presence.node() { continue; }
            match self.dialer.request(candidate.record.addr(), &request).await {
                Ok((answer, peer)) if peer.scope.pool() == pool.as_str()
                    && peer.scope.cell == self.dialer.identity().scope().cell
                    && peer.node.to_string() == candidate.key.node.as_str()
                    && peer.role == rtdb_identity::PoolRole::Member =>
                {
                    match answer {
                        Answer::Done => return Ok(()),
                        Answer::Refused(error) => failure = error,
                        _ => failure = peer::unauthenticated(),
                    }
                }
                Ok(_) => failure = peer::unauthenticated(),
                Err(error) => failure = error,
            }
        }
        Err(failure)
    }

    pub(crate) async fn resolve_family_here(&self, member: Db) -> Result<()> {
        let database = DatabaseId::from(member.0);
        let kind = WakeKind::Erasure;
        if !matches!(self.residency.wake_admitted(database, kind).await?, Verdict::Accept { .. }) {
            return Err(not_held());
        }
        let _hold = self.residency.use_holding_for(database, kind)?.ok_or_else(not_held)?;
        let writer = self.residency.seats().held(member).ok_or_else(not_held)?;
        writer.handle().confirm_head_read().await
    }

    pub(crate) async fn prune_history_here(&self, db: Db, parked: bool) -> Result<()> {
        self.residency.prune_history(db, parked).await
    }

    /// A planned move to the member `to` at `addr`: this node stops, drains and fences its segment, then asks `to` to
    /// seal the head to itself. If `to` does not, the database waits for the `awake` timer's failover.
    async fn hand_over(&self, db_id: DatabaseId, to: KeyDigest, addr: &str) -> Result<()> {
        if self.residency.acts().move_writer(Db(db_id.uuid()), to).await? != (Outcome::Redirect { writer: to }) { return Ok(()); }
        match self.dialer.request(addr, &Request::Takeover { db_id }).await?.0 {
            Answer::Verdict(Verdict::Accept { .. }) => Ok(()),
            Answer::Refused(refusal) => Err(refusal),
            other => Err(Anomaly::from_code(crate::errors::TAKEOVER, format!("{addr} did not take {db_id} over ({other:?}); it fails over after q"))),
        }
    }

    /// Drain: member `draining`, then each database moves to its `rank` successor at the drain rate; then the member
    /// record goes. Databases left at the stop timeout fail over after `q`.
    pub async fn drain(&self) {
        self.presence.begin_drain(self.residency.utilization()).await;
        self.move_all().await;
        self.presence.withdraw().await;
        self.exit.cancel();
    }

    fn successor(&self, db_id: DatabaseId) -> Option<(KeyDigest, String)> {
        self.presence.membership().pool(self.residency.seats().pool())?
            .rank(&Db(db_id.uuid()).to_string(), crate::wall_millis(self.wall.as_ref()), None)
            .into_iter()
            .filter(|candidate| &candidate.key.node != self.presence.node())
            .find_map(|candidate| Some((candidate.record.writer_key()?, candidate.record.addr().to_owned())))
    }

    async fn move_all(&self) {
        const PAGE: usize = 32;
        let mut cursor = None;
        loop {
            let mut page = self.residency.held_page(cursor, PAGE);
            let Some(last) = prioritize_move_page(&mut page) else { return };
            cursor = Some(last);
            for (db_id, _) in page {
                let moved = match self.successor(db_id) {
                    Some((to, addr)) => self.hand_over(db_id, to, &addr).await,
                    None => self.residency.park(db_id).await,
                };
                if let Err(error) = moved {
                    tracing::warn!(%db_id, code = %error.code.name, "A drain move failed; the database fails over after q");
                }
                tokio::time::sleep(self.pace).await;
            }
        }
    }
}

/// The cursor advances by database ID even when the last ID moves first in the page.
fn prioritize_move_page(page: &mut [(DatabaseId, u64)]) -> Option<DatabaseId> {
    let &(last, _) = page.last()?;
    page.sort_unstable_by_key(|&(id, bytes)| (Reverse(bytes), id));
    Some(last)
}

/// Follows the certificate standing that gates residency admission.
pub(super) async fn watch_standing(mover: &Mover, cancellation: CancellationToken) {
    let mut standing = mover.residency.standing();
    loop {
        let current = *standing.borrow_and_update();
        match current {
            Standing::Serving { .. } | Standing::Overdue { .. } => {}
            Standing::Expiring { .. } => {
                tracing::error!("The node certificate is due to expire unrenewed; handing off every holding");
                mover.move_all().await;
            }
            Standing::Expired => {
                tracing::error!("The node certificate expired; the node exits");
                mover.exit.cancel();
                return;
            }
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = mover.exit.cancelled() => return,
            changed = standing.changed() => if changed.is_err() { return },
        }
    }
}

#[cfg(test)]
#[test]
fn prioritizing_a_drain_page_advances_past_its_last_id() {
    let [first, second, third] = [1, 2, 3].map(DatabaseId::from_log_number);
    let mut page = [(first, 1), (second, 1), (third, 5)];
    assert_eq!(prioritize_move_page(&mut page), Some(third));
    assert_eq!(page, [(third, 5), (first, 1), (second, 1)]);
    assert_eq!(prioritize_move_page(&mut []), None);
}
