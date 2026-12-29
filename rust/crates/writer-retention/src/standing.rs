//! What the cell records about a database, for the passes that run without its writer.
//!
//! The log decides every fact here that a frame can state: a floor, a restore, an end. The record is a projection of it, so an
//! edit follows the acknowledgement of its frame, and a repeat of an edit that stands changes nothing.

#[cfg(any(test, feature = "test-support"))]
pub mod memory;

use rtdb_domain::time::TimeWindow;
use rtdb_log::{CommitProof, MutationError, StorageRefusal};
use rtdb_storage_encoding::coord::{Lsn, SuspensionFence, TerminalCut, Version};
use rtdb_value::timestamp::Timestamp;
use uuid::Uuid;

/// Names one state of the record. Every change of the record takes a new one.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct StandingRevision(pub u64);

/// The inclusive restore boundary, and the frame that raised it.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct RaisedFloor {
    pub position: Version,
    pub time_micros: Option<i64>,
    /// Where the raise stands in the log. The archive below it is judged at this position, never at the version.
    pub frame: Lsn,
}

/// A restore whose frame the log holds.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CommittedRestore {
    /// The digest of the retry key that ordered it.
    pub retry: [u8; 32],
    pub target: TerminalCut,
    /// The end of the log that the restore undid back to `target`.
    pub source_through: Lsn,
    pub frame: Lsn,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct LastRestore {
    pub committed: Option<CommittedRestore>,
    /// The last retry that was given up before it committed. A writer refuses this retry before it appends.
    pub given_up: Option<[u8; 32]>,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Phase {
    Live {
        /// The fence of a suspension that stands over the database and has stopped it.
        suspended_at: Option<SuspensionFence>,
        /// The move that holds the database. Its history stays as it is until the move is finished.
        moving: Option<Uuid>,
    },
    Ended(End),
}

/// Why a log ended. The log itself tells only a close from a loss.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum End {
    Dropped,
    /// A decision ended it in favour of a successor. It stays readable until its own drop.
    Decided,
    /// `proof` is what the log gave for the declaration, and names the cut up to which `successor` continues the history.
    Lost { successor: Uuid, proof: CommitProof },
}

/// One read of the record.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatabaseStanding {
    pub revision: StandingRevision,
    pub phase: Phase,
    /// `None` until the first raise.
    pub floor: Option<RaisedFloor>,
    /// Collection has settled every historical copy strictly below this version.
    pub collected_before: Version,
    pub restore: LastRestore,
}

/// A clean collection pass. It settles `before` only once a later pass finds the leases of this one past.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct CollectionPass {
    pub before: Version,
    pub now: TimeWindow,
    /// The end of every lease that the pass can have left behind.
    pub lease_end: Timestamp,
}

/// The record of a database, kept by the cell.
///
/// Each edit names the revision that it was decided on. If the record has moved on, the edit is refused with
/// [`StorageRefusal::Changed`], unless the record already states it. An edit whose answer is lost is
/// [`MutationError::Unknown`], and the caller reads again before it relies on either outcome. An applied edit answers with the
/// record that now stands.
#[async_trait::async_trait]
pub trait Standings: Send + Sync {
    /// `None` where the cell never recorded the database.
    async fn read(&self, database: Uuid) -> Result<Option<DatabaseStanding>, StorageRefusal>;

    /// Puts the committed raise `floor` in force. A floor at or below the recorded one stands. No history below `floor` may go
    /// before this answers. `image_through` is the end of the root that a parked database stands on.
    async fn raise_floor(
        &self, database: Uuid, prior: StandingRevision, floor: RaisedFloor, image_through: Option<Lsn>,
    ) -> Result<DatabaseStanding, MutationError>;

    async fn record_collection(
        &self, database: Uuid, prior: StandingRevision, pass: CollectionPass,
    ) -> Result<DatabaseStanding, MutationError>;

    /// Names the committed `restore`. A later restore on record stands.
    async fn record_restore(
        &self, database: Uuid, prior: StandingRevision, restore: CommittedRestore,
    ) -> Result<DatabaseStanding, MutationError>;

    /// Gives up `retry`, which has not committed. The caller has fenced every writer that could still append it.
    async fn give_up_restore(
        &self, database: Uuid, prior: StandingRevision, retry: [u8; 32],
    ) -> Result<DatabaseStanding, MutationError>;
}
