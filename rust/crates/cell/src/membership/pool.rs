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
        if guard.as_ref().is_none_or(|cur| snapshot.version >= cur.version) {
            *guard = Some(snapshot);
        }
    }

    pub fn invalidate(&self) {
        *self.snapshot.write() = None;
    }

    fn fresh_snapshot(&self, now_millis: i64) -> Option<PoolSnapshotRecord> {
        let guard = self.snapshot.read();
        let snap = guard.as_ref()?;
        (now_millis.saturating_sub(snap.updated_at_millis) <= self.max_staleness_millis)
            .then(|| snap.clone())
    }

    /// Looks up a pool member by writer key digest (for redirects and placement only).
    pub fn by_writer_key(&self, writer_key: [u8; 32], now_millis: i64) -> MemberStatus {
        let Some(snap) = self.fresh_snapshot(now_millis) else {
            return MemberStatus::Unknown;
        };
        match snap
            .members
            .into_iter()
            .find(|m| m.writer_key() == Some(writer_key) && m.expires_at_millis > now_millis)
        {
            Some(record) => MemberStatus::Live(record),
            None => MemberStatus::Absent,
        }
    }

    /// Looks up a pool member by its certificate node id (no `alias/` indirection).
    pub fn by_node(&self, node: &NodeId, now_millis: i64) -> MemberStatus {
        let Some(snap) = self.fresh_snapshot(now_millis) else {
            return MemberStatus::Unknown;
        };
        match snap
            .members
            .into_iter()
            .find(|m| m.node == *node && m.expires_at_millis > now_millis)
        {
            Some(record) => MemberStatus::Live(record),
            None => MemberStatus::Absent,
        }
    }

    /// Active non-draining workers of this pool (`None` if snapshot is unknown/stale).
    pub fn workers(&self, now_millis: i64) -> Option<Vec<MemberRecord>> {
        let snap = self.fresh_snapshot(now_millis)?;
        Some(snap.members.into_iter().filter(|m| m.is_worker(now_millis)).collect())
    }

    /// Pool-wide minimum readable format across every unexpired node and worker (read once per
    /// seat to build `SeatGrant.format_ceiling`, T41).
    pub fn format_minimum(&self, now_millis: i64) -> Option<u32> {
        self.fresh_snapshot(now_millis)?.format_minimum(now_millis)
    }

    /// Rendezvous-ranked placement candidates for `db_key`, filtered by `required_format` via
    /// `MemberRecord::is_candidate` (T41, T41a).
    pub fn candidates(
        &self,
        db_key: &str,
        now_millis: i64,
        required_format: Option<u32>,
    ) -> Option<Vec<MemberRecord>> {
        let snap = self.fresh_snapshot(now_millis)?;
        let eligible: Vec<MemberRecord> = snap
            .members
            .into_iter()
            .filter(|m| m.is_candidate(now_millis, required_format))
            .collect();
        let ranked = rtdb_value::rendezvous::rank(POOL_RANK_DOMAIN, db_key, &eligible, MemberRecord::rank_id);
        Some(ranked.into_iter().cloned().collect())
    }
}
