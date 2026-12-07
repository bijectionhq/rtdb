use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

use logkeeper_contract::KeyDigest;
use rtdb_identity::Clock as _;
use rtdb_store::directory::{Domain, NodeId, Pool};
use {rtdb_value::error::{Anomaly, AnomalyCategory, Result}, rtdb_budget::runtime::HostClock};
use tokio_util::sync::CancellationToken;

use crate::{
    membership::{
        self, Membership, MembershipClient,
        agent::{MembershipAgent, MembershipConfig, PresenceState, StatelessDrain},
    },
    peer::NodeRef,
    rank::MemberKey,
    records::MemberRole,
    registers::{Registers, ring_position},
};

use super::AgentOptions;

const DISPLACED_PARK_DEADLINE: Duration = Duration::from_secs(30);

pub(super) struct MemberPresence {
    clock: &'static dyn HostClock,
    pool: Pool,
    node: NodeId,
    rank_id: String,
    membership: Arc<Membership>,
    registers: Registers,
    domain: Domain,
    agent: Arc<MembershipAgent>,
    ttl: Duration,
    draining: AtomicBool,
}

impl MemberPresence {
    pub(super) fn new(
        clock: &'static dyn HostClock, pool: Pool, node: NodeId, membership: Arc<Membership>,
        registers: Registers, domain: Domain, writer: KeyDigest, addr: String, options: &AgentOptions,
    ) -> Self {
        let rank_id = options.cache.clone().unwrap_or_else(|| node.as_str().to_owned());
        let ttl = options.member_ttl.max(Duration::from_millis(100));
        let config = MembershipConfig::new(ttl, DISPLACED_PARK_DEADLINE).expect("non-zero membership config");
        let role = MemberRole::Node {
            writer_key: writer,
            addr,
            peer_cache: options.peer_cache.clone(),
            cache: options.cache.clone(),
            reads_up_to: rtdb_fold_persisted::catalog::roots::FormatFloor::READ.v as u32,
            draining: false,
            utilization: 0.0,
        };
        let agent = Arc::new(MembershipAgent::new(
            clock,
            pool.clone(),
            node.clone(),
            options.zone.clone(),
            role,
            config,
            registers.control_records(),
            Arc::new(StatelessDrain),
        ));
        Self {
            clock, pool, node, rank_id, membership, registers, domain, agent,
            ttl,
            draining: AtomicBool::new(false),
        }
    }

    pub(super) fn node(&self) -> &NodeId { &self.node }
    pub(super) fn membership(&self) -> &Arc<Membership> { &self.membership }
    pub(super) fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }

    pub(super) fn key(&self) -> MemberKey {
        MemberKey { ring: ring_position(&self.rank_id), node: self.node.clone() }
    }

    fn heartbeat(&self) -> Duration { (self.ttl / 3).max(Duration::from_millis(100)) }

    async fn publish(&self, utilization: f64) -> Result<PresenceState> {
        let draining = self.is_draining();
        self.agent.update_role(|role| {
            if let MemberRole::Node { draining: d, utilization: u, .. } = role {
                *d = draining;
                *u = utilization;
            }
        });
        let state = self.agent.renew_once().await;
        if matches!(state, PresenceState::Displaced) {
            return Err(Anomaly::new(
                AnomalyCategory::Conflict,
                "rtdb.multi/member-displaced",
                "Member key conflicted with a foreign tag",
            ));
        }
        Ok(state)
    }

    pub(super) async fn begin_drain(&self, utilization: f64) {
        self.draining.store(true, Ordering::Release);
        if let Err(error) = self.publish(utilization).await {
            tracing::warn!(code = %error.code, "Could not mark the member draining; moving anyway");
        }
    }

    pub(super) async fn withdraw(&self) {
        if let PresenceState::Active { tag, .. } = self.agent.state() {
            let records = self.registers.control_records();
            if let Ok(key) = records.member_key(&self.pool, &self.node)
                && let Err(error) = records.members().delete_tagged(&key, &tag).await
            {
                tracing::warn!(code = %error.code, "Could not delete the member record; it expires on its own");
            }
        }
    }

    pub(super) async fn writer_advertised(&self, writer: KeyDigest) -> bool {
        let now = self.clock.unix_millis();
        if let Some(view) = self.membership.pool(&self.pool)
            && view.by_writer(writer, now).is_some()
        {
            return true;
        }
        self.registers.control_records().member_by_writer(&self.pool, writer, now).await.ok().flatten().is_some()
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    pub(super) async fn node_of(&self, writer: KeyDigest) -> Option<NodeRef> {
        let now = self.clock.unix_millis();
        if let Some(view) = self.membership.pool(&self.pool)
            && let Some(candidate) = view.by_writer(writer, now)
        {
            return Some(NodeRef {
                node: candidate.key.node.to_string(),
                addr: Some(candidate.record.addr().to_owned()),
            });
        }
        let record = self.registers.control_records().member_by_writer(&self.pool, writer, now).await.ok()??;
        (record.is_node() && record.expires_at_millis > now)
            .then(|| NodeRef { node: record.node.to_string(), addr: Some(record.addr().to_owned()) })
    }

    /// The writer key and address of the member whose node id is `node`.
    pub(super) async fn member_named(&self, node: &str) -> Option<(KeyDigest, String)> {
        let record = self.registers.control_records().read_member(&self.pool, &NodeId::new(node)).await.ok()??;
        Some((record.writer_key()?, record.addr().to_owned()))
    }
}

pub(super) async fn run_heartbeat(
    presence: &MemberPresence, utilization: impl Fn() -> f64, exit: &CancellationToken, cancellation: CancellationToken,
) {
    let refresh = presence.heartbeat();
    let mut bound = false;
    loop {
        if exit.is_cancelled() || presence.is_draining() { return; }
        if !bound {
            let records = presence.registers.control_records();
            match records.bind_pool_domain(&presence.pool, &presence.domain).await {
                Ok(()) => bound = true,
                Err(error) if error.category == AnomalyCategory::Incorrect => {
                    tracing::error!(code = %error.code, message = ?error.message, "This node serves another storage domain than its pool; exiting");
                    exit.cancel();
                    return;
                }
                Err(error) => tracing::warn!(code = %error.code, "Could not bind the pool to its storage domain"),
            }
        }
        if bound && let Err(error) = presence.publish(utilization()).await {
            if error.code == "rtdb.multi/member-displaced" {
                tracing::error!(code = %error.code, "Node member advertisement displaced by foreign tag; exiting");
                exit.cancel();
                return;
            }
            tracing::warn!(code = %error.code, "Could not refresh the member record");
        }
        tokio::select! {
            _ = cancellation.cancelled() => return,
            _ = exit.cancelled() => return,
            _ = tokio::time::sleep(refresh) => {}
        }
    }
}

pub(super) async fn run_membership(presence: &MemberPresence, client: &MembershipClient, cancellation: CancellationToken) {
    let heartbeat = presence.heartbeat();
    let mut ticks = membership::interval(heartbeat.min(membership::POLL_EVERY));
    cancellation.run_until_cancelled(async {
        loop {
            ticks.tick().await;
            if let Err(error) = presence.membership.refresh_node(
                &presence.registers, client, &presence.pool, &presence.node, &presence.clock, heartbeat, presence.is_draining(),
            ).await {
                tracing::warn!(code = %error.code, pool = %presence.pool, "Could not refresh pool membership");
            }
        }
    }).await;
}

#[cfg(test)]
mod tests {
    use super::*;
    use rtdb_identity::SystemClock;
    use rtdb_testkit::memory_store::MemoryStore;

    #[tokio::test]
    async fn member_identity_stays_on_its_cache_ring_and_publishes_conditionally() {
        let mut options = AgentOptions::default();
        options.cache = Some("cache-life".into());
        let registers = Registers::new(Arc::new(MemoryStore::default()));
        let presence = MemberPresence::new(
            &SystemClock, Pool::new("p"), NodeId::new("n"), Arc::default(),
            registers.clone(), Domain::new("d"),
            [1; 32], "localhost:1".into(), &options,
        );
        assert!(matches!(presence.publish(0.5).await.unwrap(), PresenceState::Active { .. }));
        let before = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap();
        assert_eq!(before.utilization(), 0.5);
        assert!(!before.draining());
        presence.begin_drain(1.0).await;
        let after = registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().unwrap();
        assert_eq!(after.utilization(), 1.0);
        assert!(after.draining());
        assert_eq!(before.rank_id(), after.rank_id());
        assert_eq!(presence.key().ring, ring_position("cache-life"));
        presence.withdraw().await;
        assert!(registers.control_records().read_member(&Pool::new("p"), presence.node()).await.unwrap().is_none());
    }
}
