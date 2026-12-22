//! What lets this crate destroy a segment's data key. Logkeeper's deletion takes a [`DeadKey`], which only its own
//! admissions make. [`EndedLog`] and [`PreBarrierAuthorization`] each hold one admission, and give a key only once the
//! host's own holds are checked too.
//!
//! Both admissions read the public head register. A restore reads the head through a private view, which can be cancelled
//! back to its base version, so a log bound to a restore authorizes no deletion.

use logkeeper_contract::{DeadKey, ListedSegmentKey, Lsn, ReadResult, Refusal, SegmentId};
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
    /// `end` is the ending the record names. This crate cannot see the record, so it takes that on trust. Only the ledger's
    /// `collection::ending` calls this, on a record it read back from the store, and a source rule refuses any other caller.
    pub fn recorded(db: Uuid, end: Lsn) -> Self { Self { db, end } }

    /// An ending with no record, for tests of the log itself.
    #[cfg(any(test, feature = "test-fixtures"))]
    pub fn fixture(db: Uuid, end: Lsn) -> Self { Self { db, end } }

    pub(super) fn db(&self) -> Uuid { self.db }

    pub fn end(&self) -> Lsn { self.end }
}

impl EndedLog {
    /// The key of any segment of the ended database. No segment is installed after a final `End`.
    pub(super) fn dead_key(&self, segment: SegmentId) -> DeadKey {
        self.keys.key(segment)
    }
}

impl PreBarrierAuthorization {
    /// The key of `listed`, if it is older than every segment the head needs and nothing of the host names its segment.
    pub(super) fn dead_key(&self, listed: &ListedSegmentKey) -> Option<DeadKey> {
        if self.reachability.protects(listed.segment) { None } else { self.covered.key(listed) }
    }
}

impl DatabaseLog {
    /// Refuses a log whose head reads go through a restore's private view.
    pub(super) fn require_public_head(&self) -> ReadResult<()> {
        if self.restore.is_some() { Err(Refusal::InvalidBasis) } else { Ok(()) }
    }

    /// The only place this crate deletes a segment key.
    pub(super) async fn delete_segment_key(&self, dead: &DeadKey) -> Result<()> {
        self.segment_keys.delete(dead).await.map_err(segment_key_error_to_anomaly)
    }
}
