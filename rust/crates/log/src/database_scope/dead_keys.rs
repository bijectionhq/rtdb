//! What lets this crate destroy a segment's data key. The only deletion takes a [`DeadSegmentKey`], and only
//! [`EndedLog`] and [`PreBarrierAuthorization`] make one, so a segment id alone deletes no key.
//!
//! Both rest on the public head register. A restore reads the head through a private view, which can be cancelled back to
//! its base version, so a log bound to a restore authorizes no deletion.

use logkeeper_contract::{DbRef, ListedSegmentKey, Lsn, ReadResult, Refusal, SegmentId};
use rtdb_value::error::Result;
use uuid::Uuid;

use super::{DatabaseLog, EndedLog, PreBarrierAuthorization, segment_key_error_to_anomaly};

/// The host's stored record that gives up a database's whole history: its disposal, or the release of its declared loss.
/// The host writes either one only after it checked that nothing holds the database.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct HistoryGivenUp {
    db: Uuid,
    end: Lsn,
}

impl HistoryGivenUp {
    /// `end` is the ending the record names. Call this only on a record read back from the store.
    pub fn recorded(db: Uuid, end: Lsn) -> Self { Self { db, end } }

    pub(super) fn db(&self) -> Uuid { self.db }

    pub fn end(&self) -> Lsn { self.end }
}

/// A segment whose data key may be destroyed.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct DeadSegmentKey {
    db: DbRef,
    segment: SegmentId,
}

impl DeadSegmentKey {
    pub(super) fn db(&self) -> &DbRef { &self.db }
}

impl EndedLog {
    /// The key of any segment of the ended database. No segment is installed after a final `End`.
    pub(super) fn dead_key(&self, segment: SegmentId) -> DeadSegmentKey {
        DeadSegmentKey { db: self.db().clone(), segment }
    }
}

impl PreBarrierAuthorization {
    /// The key of `listed`, once the whole live chain was checked and `listed` was created before every key on it.
    pub(super) fn dead_key(&self, db: &DbRef, listed: &ListedSegmentKey) -> Option<DeadSegmentKey> {
        (self.unchecked.is_empty() && db.db.0 == self.database
            && self.reachability.precedes_chain(&self.domain, self.ceiling, listed))
        .then(|| DeadSegmentKey { db: DbRef { pool: listed.pool.clone(), ..db.clone() }, segment: listed.segment })
    }
}

impl DatabaseLog {
    /// Refuses a log whose head reads go through a restore's private view.
    pub(super) fn require_public_head(&self) -> ReadResult<()> {
        if self.restore.is_some() { Err(Refusal::InvalidBasis) } else { Ok(()) }
    }

    /// The only place this crate deletes a segment key.
    pub(super) async fn delete_segment_key(&self, dead: &DeadSegmentKey) -> Result<()> {
        self.segment_keys.delete(&dead.db, dead.segment).await.map_err(segment_key_error_to_anomaly)
    }
}
