//! Successors (IDEAL §6.2 step 3): an erase patches the pages of a file its footprint reached by recording, in the
//! keyring of each, `successor[page] = (patch, page′, scope)`, where page `page′` of the patch unit holds the page
//! re-encoded with every version the erase hides replaced by an erase slot, at the same plaintext length; and, on the
//! first page of the file's metadata object, a successor naming the metadata rebuilt over the patched pages.
//! The catalog keeps naming the file it published; what a reader opens is the file through the successors scoped to the
//! nearest of its lineage, page by page, so a file is never emptied and every page no erase reached reads as stored.

use std::{fmt, sync::Arc};

use rtdb_format::log::proto::publication;
use rtdb_value::error::Result;

/// The successors the reading database follows.
#[async_trait::async_trait]
pub trait Successors: Send + Sync + fmt::Debug {
    /// `file` as the reading database opens it: itself where no successor applies, and otherwise its view through
    /// every successor it follows, page by page.
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Arc<publication::File>>;

    /// Whether no successor can apply, so that a file view read without following is already the reader's.
    fn none_apply(&self) -> bool { false }
}

/// No successor applies: what a catalog follows before its writer names the reading database.
#[derive(Debug)]
pub struct NoSuccessors;

#[async_trait::async_trait]
impl Successors for NoSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Arc<publication::File>> { Ok(Arc::clone(file)) }

    fn none_apply(&self) -> bool { true }
}
