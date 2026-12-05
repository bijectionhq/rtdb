use std::sync::{Arc, atomic::{AtomicBool, Ordering}};
use std::time::Duration;

use logkeeper_contract::KeyDigest;
use rtdb_identity::Clock as _;
use rtdb_store::directory::{Domain, NodeId, Pool};
use {rtdb_value::error::{AnomalyCategory, Result}, rtdb_budget::runtime::HostClock};
use tokio_util::sync::CancellationToken;

use crate::{
    edge::writer_digest,
    membership::{self, Membership, MembershipClient},
    peer::NodeRef,
    registers::{Registers, member::{MemberKey, MemberRecord, MemberRole}, ring_position},
    wire::parse_writer,
};

use super::AgentOptions;

pub(super) struct MemberPresence {
    clock: &'static dyn HostClock,
    pool: Pool,
    node: NodeId,
    membership: Arc<Membership>,
    registers: Registers,
    domain: Domain,
    advertisement: MemberRecord,
    ttl: Duration,
    max_open: usize,
    draining: AtomicBool,
}

impl MemberPresence {
    pub(super) fn new(
        clock: &'static dyn HostClock, pool: Pool, node: NodeId, membership: Arc<Membership>,
        registers: Registers, domain: Domain, writer: KeyDigest, addr: String, options: &AgentOptions,
    ) -> Self {
        Self {
            clock, pool, node, membership, registers, domain,
            ttl: options.member_ttl,
            max_open: options.admission.max_open,
            draining: AtomicBool::new(false),
            advertisement: MemberRecord {
                role: MemberRole::Node,
                zone: options.zone.clone(),
                addr,
                key_digest: writer_digest(writer),
                peer_cache: options.peer_cache.clone(),
                cache: options.cache.clone(),
                reads_up_to: rtdb_fold_persisted::catalog::roots::FormatFloor::READ.v as u32,
                draining: false,
                utilization: 0.0,
                expires_at: 0,
            },
        }
    }

    pub(super) fn node(&self) -> &NodeId { &self.node }
    pub(super) fn membership(&self) -> &Arc<Membership> { &self.membership }
    pub(super) fn is_draining(&self) -> bool { self.draining.load(Ordering::Acquire) }

    pub(super) fn key(&self) -> MemberKey {
        MemberKey { ring: ring_position(self.advertisement.rank_id(&self.node)), node: self.node.clone() }
    }

    fn heartbeat(&self) -> Duration { (self.ttl / 3).max(Duration::from_millis(100)) }

    fn record(&self, held: usize) -> MemberRecord {
        MemberRecord {
            draining: self.is_draining(),
            utilization: (held as f64 / self.max_open.max(1) as f64).min(1.0),
            expires_at: self.clock.unix_millis() + self.ttl.as_millis() as i64,
            ..self.advertisement.clone()
        }
    }

    async fn publish(&self, held: usize) -> Result<MemberKey> {
        self.registers.members().advertise_member(&self.pool, &self.node, &self.record(held)).await
    }

    pub(super) async fn begin_drain(&self, held: usize) -> Option<MemberKey> {
        self.draining.store(true, Ordering::Release);
        let key = match self.publish(held).await {
            Ok(key) => Some(key),
            Err(error) => {
                tracing::warn!(code = %error.code, "Could not mark the member draining; moving anyway");
                None
            }
        };
        key
    }

    pub(super) async fn withdraw(&self, key: Option<MemberKey>) {
        if let Some(key) = key
            && let Err(error) = self.registers.members().withdraw_member(&self.pool, &key).await
        {
            tracing::warn!(code = %error.code, "Could not delete the member record; it expires on its own");
        }
    }

    pub(super) async fn writer_advertised(&self, writer: KeyDigest) -> bool {
        let now = self.clock.unix_millis();
        self.registers.members().member_by_writer(&self.pool, &writer_digest(writer)).await.ok().flatten()
            .is_some_and(|(_, record)| record.expires_at > now)
    }

    /// The member advertising writer key `writer`, as a redirect names it.
    pub(super) async fn node_of(&self, writer: KeyDigest) -> Option<NodeRef> {
        let (key, record) = self.registers.members().member_by_writer(&self.pool, &writer_digest(writer)).await.ok()??;
        (record.role == crate::registers::member::MemberRole::Node && record.expires_at > self.clock.unix_millis())
            .then(|| NodeRef { node: key.node.to_string(), addr: Some(record.addr) })
    }

    /// The writer key and address of the member whose node id is `node`.
    pub(super) async fn member_named(&self, node: &str) -> Option<(KeyDigest, String)> {
        let (_, record) = self.registers.members().member_by_node(&self.pool, &NodeId::new(node)).await.ok()??;
        Some((parse_writer(&record.key_digest)?, record.addr))
    }

}

pub(super) async fn run_heartbeat(
    presence: &MemberPresence, held: impl Fn() -> usize, exit: &CancellationToken, cancellation: CancellationToken,
) {
    let refresh = presence.heartbeat();
    let mut bound = false;
    loop {
        if exit.is_cancelled() || presence.is_draining() { return; }
        if !bound {
            match presence.registers.shared().pool_domains().bind_pool_domain(&presence.pool, &presence.domain).await {
                Ok(()) => bound = true,
                Err(error) if error.category == AnomalyCategory::Incorrect => {
                    tracing::error!(code = %error.code, message = ?error.message, "This node serves another storage domain than its pool; exiting");
                    exit.cancel();
                    return;
                }
                Err(error) => tracing::warn!(code = %error.code, "Could not bind the pool to its storage domain"),
            }
        }
        if bound && let Err(error) = presence.publish(held()).await {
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

    #[test]
    fn member_identity_stays_on_its_cache_ring_as_utilization_and_draining_change() {
        let mut options = AgentOptions::default();
        options.cache = Some("cache-life".into());
        options.admission.max_open = 4;
        let presence = MemberPresence::new(
            &SystemClock, Pool::new("p"), NodeId::new("n"), Arc::default(),
            Registers::new(Arc::new(MemoryStore::default())), Domain::new("d"),
            [1; 32], "localhost:1".into(), &options,
        );
        let before = presence.record(2);
        assert_eq!(before.utilization, 0.5);
        assert!(!before.draining);
        presence.draining.store(true, Ordering::Release);
        let after = presence.record(5);
        assert_eq!(after.utilization, 1.0);
        assert!(after.draining);
        assert_eq!(before.rank_id(presence.node()), after.rank_id(presence.node()));
        assert_eq!(presence.key().ring, ring_position("cache-life"));
    }
}
