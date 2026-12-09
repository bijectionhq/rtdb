//! `PoolMembership` Monitor answering `Live | Absent | Unknown` (Pass C §1.7, §2, §3.3, T24, T41,
//! I05-15, I05-28).
//!
//! Replaces `alias/` lookups, `.ok().flatten()` liveness checks, and `databases.rs`'s separate
//! worker list.

use std::sync::Arc;

use parking_lot::RwLock;
use rtdb_store::register::NodeId;

use super::PoolView;
use crate::records::MemberRecord;
pub use super::snapshot_step::{
    LookupStatus, SnapshotMember, SnapshotView, is_snapshot_fresh, lookup_by_node,
    lookup_by_writer_key, should_install_snapshot,
};

const POOL_RANK_DOMAIN: &[u8] = b"rtdb.cell.pool-membership.v1\0";

/// Three-valued liveness answer for writer-key and node-id lookups (I05-15, T24):
/// a missing or stale snapshot is [`MemberStatus::Unknown`], never collapsed into `Absent`.
pub type MemberStatus = LookupStatus<MemberRecord>;

fn snapshot_members(snap: &PoolView) -> Vec<SnapshotMember<&NodeId, &MemberRecord>> {
    snap.records()
        .iter()
        .map(|m| SnapshotMember {
            node: &m.node,
            writer_key: m.writer_key(),
            expires_at_millis: m.expires_at_millis,
            record: m,
        })
        .collect()
}

/// Pool membership Monitor holding the latest [`PoolView`]: its summary's publish version orders installs, and the
/// summary's publish time decides freshness.
pub struct PoolMembership {
    max_staleness_millis: i64,
    snapshot: RwLock<Option<Arc<PoolView>>>,
}

impl PoolMembership {
    pub fn new(max_staleness_millis: i64) -> Self {
        Self { max_staleness_millis: max_staleness_millis.max(1), snapshot: RwLock::new(None) }
    }

    pub fn install(&self, snapshot: Arc<PoolView>) {
        let mut guard = self.snapshot.write();
        if should_install_snapshot(guard.as_ref().map(|cur| cur.version), snapshot.version) {
            *guard = Some(snapshot);
        }
    }

    pub fn invalidate(&self) {
        *self.snapshot.write() = None;
    }

    fn fresh_snapshot(&self, now_millis: i64) -> Option<Arc<PoolView>> {
        let guard = self.snapshot.read();
        let snap = guard.as_ref()?;
        is_snapshot_fresh(snap.updated_at(), now_millis, self.max_staleness_millis)
            .then(|| Arc::clone(snap))
    }

    /// Looks up a pool member by writer key digest (for redirects and placement only).
    pub fn by_writer_key(&self, writer_key: [u8; 32], now_millis: i64) -> MemberStatus {
        let guard = self.snapshot.read();
        let members = guard.as_deref().map(snapshot_members).unwrap_or_default();
        let view = guard.as_ref().map(|snap| SnapshotView {
            updated_at_millis: snap.updated_at(),
            members: &members,
        });
        match lookup_by_writer_key(view, self.max_staleness_millis, writer_key, now_millis) {
            LookupStatus::Live(record) => MemberStatus::Live(record.clone()),
            LookupStatus::Absent => MemberStatus::Absent,
            LookupStatus::Unknown => MemberStatus::Unknown,
        }
    }

    /// Looks up a pool member by its certificate node id (no `alias/` indirection).
    pub fn by_node(&self, node: &NodeId, now_millis: i64) -> MemberStatus {
        let guard = self.snapshot.read();
        let members = guard.as_deref().map(snapshot_members).unwrap_or_default();
        let view = guard.as_ref().map(|snap| SnapshotView {
            updated_at_millis: snap.updated_at(),
            members: &members,
        });
        match lookup_by_node(view, self.max_staleness_millis, &node, now_millis) {
            LookupStatus::Live(record) => MemberStatus::Live(record.clone()),
            LookupStatus::Absent => MemberStatus::Absent,
            LookupStatus::Unknown => MemberStatus::Unknown,
        }
    }

    /// Active non-draining workers of this pool (`None` if snapshot is unknown/stale).
    pub fn workers(&self, now_millis: i64) -> Option<Vec<MemberRecord>> {
        let snap = self.fresh_snapshot(now_millis)?;
        Some(snap.records().iter().filter(|m| m.is_worker(now_millis)).cloned().collect())
    }

    /// Leadership schema eligibility across every unexpired node and worker in this pool (Pass B §3.3, TB-25).
    pub fn schema_eligible(
        &self,
        candidate: &rtdb_history::admission::SchemaInventory,
        admitted: &rtdb_history::admission::AdmittedSchemas,
        now_millis: i64,
    ) -> bool {
        self.fresh_snapshot(now_millis).is_some_and(|snap| {
            let unexpired = snap.records()
                .iter()
                .filter(|m| m.expires_at_millis > now_millis)
                .filter_map(MemberRecord::schemas);
            admitted.eligible_advertised(candidate, unexpired)
        })
    }

    /// Rendezvous-ranked placement candidates for `db_key`, filtered by `required_schemas` via
    /// `MemberRecord::is_candidate`.
    pub fn candidates(
        &self,
        db_key: &str,
        now_millis: i64,
        required_schemas: Option<&rtdb_history::admission::AdmittedSchemas>,
    ) -> Option<Vec<MemberRecord>> {
        let snap = self.fresh_snapshot(now_millis)?;
        let eligible: Vec<MemberRecord> = snap
            .records()
            .iter()
            .filter(|m| m.is_candidate(now_millis, required_schemas))
            .cloned()
            .collect();
        let ranked = rtdb_value::rendezvous::rank(POOL_RANK_DOMAIN, db_key, &eligible, MemberRecord::rank_id);
        Some(ranked.into_iter().cloned().collect())
    }
}
