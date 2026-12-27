//! One observed head, for a crate above the log that decides by its revision and its annex alone.
//!
//! The head record, its version and the refusals of its register stay inside this crate.

use async_trait::async_trait;
use logkeeper_contract::{Head, HeadVersion, Refusal, Versioned, WriteError};
use rtdb_value::error::Result;

use crate::{DatabaseLog, deadline::HeadRoots, head_annex::HeadAnnex};

/// The revision of a database's head register. Every write of the head raises it.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct HeadRevision(u64);

impl HeadRevision {
    pub fn number(self) -> u64 { self.0 }
}

impl From<HeadVersion> for HeadRevision {
    fn from(version: HeadVersion) -> Self { Self(version.0) }
}

/// A head as one read or one write of its register returned it.
pub struct HeadSnapshot(Versioned<Head>);

impl HeadSnapshot {
    pub fn revision(&self) -> HeadRevision { self.0.version.into() }

    /// Whether a writer's segment is open, so that the database can take commits.
    pub fn is_hot(&self) -> bool { matches!(self.0.value, Head::Open { .. }) }
}

/// The head of one database, for a crate that reads it, reads its annex and moves it on. The log carries the acts out, and no
/// other act of the log is in reach.
#[async_trait]
pub trait HeadSnapshots: Send + Sync {
    async fn head_snapshot(&self) -> Result<HeadSnapshot>;

    async fn snapshot_annex(&self, head: &HeadSnapshot) -> Result<HeadAnnex>;

    /// Moves the head over `head` without a change of what it names. `None` while an append is not decided, and if another
    /// writer moved or ended the head.
    async fn advance_head(&self, head: HeadSnapshot) -> Result<Option<HeadSnapshot>>;
}

#[async_trait]
impl HeadSnapshots for DatabaseLog {
    async fn head_snapshot(&self) -> Result<HeadSnapshot> {
        self.observe_head().await.map(|observed| HeadSnapshot(observed.into_head())).map_err(crate::log_error)
    }

    async fn snapshot_annex(&self, head: &HeadSnapshot) -> Result<HeadAnnex> {
        self.read_annex(&head.0).await.map_err(crate::log_error)
    }

    async fn advance_head(&self, head: HeadSnapshot) -> Result<Option<HeadSnapshot>> {
        if self.snapshot_annex(&head).await?.has_pending_row_deadline_append() { return Ok(None); }
        match self.publish_head_roots(HeadRoots::of(head.0).map_err(crate::log_error)?).await {
            Ok(moved) => Ok(Some(HeadSnapshot(moved))),
            Err(WriteError::Definite(Refusal::HeadMoved { .. } | Refusal::Ended { .. } | Refusal::Busy)) => Ok(None),
            Err(error) => Err(crate::write_error(error)),
        }
    }
}
