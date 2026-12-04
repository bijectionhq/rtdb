//! Successors (IDEAL §6.2 step 3): an erase replaces a file for the issuing database and its descendants by recording,
//! in the keyring of the file's data object, `successor[page] = (patch, page′, scope)` on each page of the data object
//! its footprint reached, where entry `page′` of the patch object holds the replacement descriptor.
//! The catalog keeps naming the file it published; what a reader opens is the descriptor the successors lead to: a
//! successor on any page of the data object, scoped to the nearest of the reader's lineage, replaces the file.

use std::{fmt, sync::Arc};

use rtdb_format::log::proto::publication;
use rtdb_types::Result;

/// The successors the reading database follows.
#[async_trait::async_trait]
pub trait Successors: Send + Sync + fmt::Debug {
    /// The descriptor that replaces `file` for the reading database, following successor after successor: `file`
    /// itself where none applies, and `None` where an erase removed every version the file held.
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Option<Arc<publication::File>>>;

    /// Whether no successor can apply, so that a file view read without following is already the reader's.
    fn none_apply(&self) -> bool { false }
}

/// No successor applies: what a catalog follows before its writer names the reading database.
#[derive(Debug)]
pub struct NoSuccessors;

#[async_trait::async_trait]
impl Successors for NoSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Option<Arc<publication::File>>> { Ok(Some(Arc::clone(file))) }

    fn none_apply(&self) -> bool { true }
}
