//! Successors (IDEAL §6.2 step 3): an erase patches the pages of a file its footprint reached by recording, in the
//! keyring of each, `successor[page] = (patch, page′, scope)`, where page `page′` of the patch unit holds the page
//! re-encoded with every version the erase hides replaced by an erase slot, at the same plaintext length; and, on the
//! first page of the file's metadata object, a successor naming the metadata rebuilt over the patched pages.
//! The catalog keeps naming the file it published; what a reader opens is the file through the successors scoped to the
//! nearest of its lineage, page by page, so a file is never emptied and every page no erase reached reads as stored.

use std::{collections::BTreeSet, fmt, sync::Arc};

use crate::proto::publication;
use rtdb_storage_encoding::coord::Version;
use rtdb_value::error::Result;

#[path = "successors_step.rs"]
#[cfg_attr(all(verus_keep_ghost, feature = "verus"), verifier::verify)]
mod successors_step;

use successors_step::View;

/// The erases whose patches a file is read through, each by its issuer and its position in the issuer's ledger.
pub type PatchedBy = BTreeSet<([u8; 16], Version)>;

/// A file as the reading database opens it. A read of it holds the masks of every erase in `patched_by`
/// (`spec/erasure.allium` `MasksHoldEveryPatchRead`).
#[derive(Clone, Debug)]
pub struct FollowedFile {
    pub file: Arc<publication::File>,
    pub patched_by: PatchedBy,
}

impl FollowedFile {
    /// `file` as it was published, which no erase patched for this reader.
    pub fn unpatched(file: &Arc<publication::File>) -> Self {
        Self { file: Arc::clone(file), patched_by: PatchedBy::new() }
    }
}

/// The successors the reading database follows.
#[async_trait::async_trait]
pub trait Successors: Send + Sync + fmt::Debug {
    /// `file` as the reading database opens it: itself where no successor applies, and otherwise its view through
    /// every successor it follows, page by page.
    async fn follow(&self, file: &Arc<publication::File>) -> Result<FollowedFile>;

    /// Whether no successor can apply, so that a file view read without following is already the reader's.
    fn none_apply(&self) -> bool { successors_step::none_apply(View::Followed) }
}

/// No successor applies: what a catalog follows before its writer names the reading database.
#[derive(Debug)]
pub struct NoSuccessors;

#[async_trait::async_trait]
impl Successors for NoSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<FollowedFile> { Ok(FollowedFile::unpatched(file)) }

    fn none_apply(&self) -> bool { successors_step::none_apply(View::Published) }
}
