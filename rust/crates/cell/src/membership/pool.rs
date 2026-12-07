//! `PoolMembership` Monitor answering `Live | Absent | Unknown` (Pass C §1.7, §2, §3.3, T24, T41,
//! I05-15, I05-28).
//!
//! Replaces `alias/` lookups, `.ok().flatten()` liveness checks, and `databases.rs`'s separate
//! worker list.

use parking_lot::RwLock;
use rtdb_store::directory::NodeId;

use crate::records::{MemberRecord, PoolSnapshotRecord};

const POOL_RANK_DOMAIN: &[u8] = b"rtdb.cell.pool-membership.v1\0";

/// Three-valued liveness answer for writer-key and node-id lookups (I05-15, T24):
/// a missing or stale snapshot is [`MemberStatus::Unknown`], never collapsed into `Absent`.
#[derive(Clone, Debug, PartialEq)]
pub enum MemberStatus {
    Live(MemberRecord),
    Absent,
    Unknown,
}

/// Pure snapshot monotonicity predicate (no async, no store types; Pass C4).
pub const fn should_install_snapshot(current_version: Option<u64>, incoming_version: u64) -> bool {
    match current_version {
        Some(cur) => incoming_version >= cur,
        None => true,
    }
}

/// Pure snapshot freshness predicate (no async, no store types; Pass C4).
pub const fn is_snapshot_fresh(updated_at_millis: i64, now_millis: i64, max_staleness_millis: i64) -> bool {
    now_millis.saturating_sub(updated_at_millis) <= max_staleness_millis
}

/// Pure writer-key lookup over a snapshot (no async, no store types; Pass C4).
pub fn lookup_by_writer_key(
    snapshot: Option<&PoolSnapshotRecord>,
    max_staleness_millis: i64,
    writer_key: [u8; 32],
    now_millis: i64,
) -> MemberStatus {
    let Some(snap) = snapshot.filter(|s| is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis)) else {
        return MemberStatus::Unknown;
    };
    match snap
        .members
        .iter()
        .find(|m| m.writer_key() == Some(writer_key) && m.expires_at_millis > now_millis)
    {
        Some(record) => MemberStatus::Live(record.clone()),
        None => MemberStatus::Absent,
    }
}

/// Pure node-id lookup over a snapshot (no async, no store types; Pass C4).
pub fn lookup_by_node(
    snapshot: Option<&PoolSnapshotRecord>,
    max_staleness_millis: i64,
    node: &NodeId,
    now_millis: i64,
) -> MemberStatus {
    let Some(snap) = snapshot.filter(|s| is_snapshot_fresh(s.updated_at_millis, now_millis, max_staleness_millis)) else {
        return MemberStatus::Unknown;
    };
    match snap
        .members
        .iter()
        .find(|m| m.node == *node && m.expires_at_millis > now_millis)
    {
        Some(record) => MemberStatus::Live(record.clone()),
        None => MemberStatus::Absent,
    }
}

/// Pool membership Monitor holding the latest verified [`PoolSnapshotRecord`].
pub struct PoolMembership {
    max_staleness_millis: i64,
    snapshot: RwLock<Option<PoolSnapshotRecord>>,
}

impl PoolMembership {
    pub fn new(max_staleness_millis: i64) -> Self {
        Self { max_staleness_millis: max_staleness_millis.max(1), snapshot: RwLock::new(None) }
    }

    pub fn install(&self, snapshot: PoolSnapshotRecord) {
        let mut guard = self.snapshot.write();
        if should_install_snapshot(guard.as_ref().map(|cur| cur.version), snapshot.version) {
            *guard = Some(snapshot);
        }
    }

    pub fn invalidate(&self) {
        *self.snapshot.write() = None;
    }

    fn fresh_snapshot(&self, now_millis: i64) -> Option<PoolSnapshotRecord> {
        let guard = self.snapshot.read();
        let snap = guard.as_ref()?;
        is_snapshot_fresh(snap.updated_at_millis, now_millis, self.max_staleness_millis)
            .then(|| snap.clone())
    }

    /// Looks up a pool member by writer key digest (for redirects and placement only).
    pub fn by_writer_key(&self, writer_key: [u8; 32], now_millis: i64) -> MemberStatus {
        let guard = self.snapshot.read();
        lookup_by_writer_key(guard.as_ref(), self.max_staleness_millis, writer_key, now_millis)
    }

    /// Looks up a pool member by its certificate node id (no `alias/` indirection).
    pub fn by_node(&self, node: &NodeId, now_millis: i64) -> MemberStatus {
        let guard = self.snapshot.read();
        lookup_by_node(guard.as_ref(), self.max_staleness_millis, node, now_millis)
    }

    /// Active non-draining workers of this pool (`None` if snapshot is unknown/stale).
    pub fn workers(&self, now_millis: i64) -> Option<Vec<MemberRecord>> {
        let snap = self.fresh_snapshot(now_millis)?;
        Some(snap.members.into_iter().filter(|m| m.is_worker(now_millis)).collect())
    }

    /// Leadership schema eligibility across every unexpired node and worker in this pool (Pass B §3.3, TB-25).
    pub fn schema_eligible(
        &self,
        candidate: &rtdb_history::admission::SchemaInventory,
        admitted: &rtdb_history::admission::AdmittedSchemas,
        now_millis: i64,
    ) -> bool {
        self.fresh_snapshot(now_millis)
            .is_some_and(|snap| snap.schema_eligible(candidate, admitted, now_millis))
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
            .members
            .into_iter()
            .filter(|m| m.is_candidate(now_millis, required_schemas))
            .collect();
        let ranked = rtdb_value::rendezvous::rank(POOL_RANK_DOMAIN, db_key, &eligible, MemberRecord::rank_id);
        Some(ranked.into_iter().cloned().collect())
    }
}
