//! The read the cell admits for a session's statements (Pass J §3.1 stage 1), held by the session through this
//! handle until each statement binds and opens the tables it scans; and the unscoped admission that produces one.
//! The session names only this handle: the fold's admitted values pass through it to the query engine.

use std::sync::Arc;

use rtdb_fold_core::erasure::{EraseBasis, LineageErasures};
use rtdb_fold_persisted::read::{AdmittedCut, AdmittedRead, DatabaseCapture};
use rtdb_value::{coord::TimedCut as Cut, error::Result};

use super::{
    DatabaseHandle,
    read_capture::{self, CapturedHead},
    read_files::DatabaseFiles,
    read_selector::ReadSelector,
};

/// A read the cell admitted: a cut of one head, or across shards (SHARD-v1 §4) each touched shard's cut at one
/// version. Binding reads its catalog unloaded; a statement opens exactly the stored tables it scans.
#[derive(Clone, Debug)]
pub struct HeldRead(AdmittedRead);

impl HeldRead {
    /// The read's cut: its own at one shard, the version `v_r` across shards.
    pub fn cut(&self) -> Cut {
        self.0.cut()
    }

    /// The admitted read, for the query engine that binds a statement against it and opens its tables.
    pub fn into_admitted(self) -> AdmittedRead {
        self.0
    }

    /// The read at `cut` of `head` (stage 1 at one head).
    pub fn at(head: &CapturedHead, cut: Cut) -> Result<Self> {
        read_capture::admit_cut(head, cut).map(Self::from)
    }

    /// One partition: the catalog part's read at its own cut, with no table resident, over `storage`'s files.
    pub fn catalog_capture(&self, storage: &DatabaseFiles) -> Result<DatabaseCapture> {
        AdmittedRead::Cut(self.0.catalog().clone()).unloaded(Arc::clone(storage.engine_files()))
    }
}

impl From<AdmittedCut> for HeldRead {
    fn from(cut: AdmittedCut) -> Self {
        Self(AdmittedRead::Cut(cut))
    }
}

impl From<AdmittedRead> for HeldRead {
    fn from(read: AdmittedRead) -> Self {
        Self(read)
    }
}

impl EraseBasis for HeldRead {
    fn erase_position(&self) -> u64 {
        self.0.erase_position()
    }

    fn erase_masks(&self) -> Arc<LineageErasures> {
        self.0.erase_masks()
    }
}

impl DatabaseHandle {
    /// The admitted cut an unscoped read is served from: the mirrored head's where it admits `at` as the confirmed
    /// head would, the history floor of the mirror's own image included, otherwise the confirmed one's (the writer's
    /// own for a linearizable read, the coalesced one otherwise). A floor raised past the mirror only makes a cut
    /// refusable from then on: the mirror's files still hold every version at it.
    pub async fn admit_read(&self, storage: &DatabaseFiles, at: ReadSelector) -> Result<AdmittedCut> {
        let head = if let Some(mirrored) = self.mirrored_head(at).await? {
            Arc::new(mirrored)
        } else if at.is_linearizable() {
            Arc::new(self.linearizable_head().await?)
        } else {
            self.coalesced_head().await?
        };
        let admission = self.admit_replica_read(at.required_basis().map(|basis| basis.position())).await?;
        let read = read_capture::admit(&admission.mask(&head), storage, at).await?;
        admission.require_cut(read.cut().basis.position())?;
        Ok(read)
    }
}
