//! Successors (IDEAL §6.2 step 3): an erase replaces a file for the issuing database and its descendants by recording,
//! in the keyring of the file's data object, a successor naming a patch object that holds the replacement descriptor.
//! The catalog keeps naming the file it published; what a reader opens is the descriptor the successors lead to.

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

    /// The bytes that replace, for the reading database, the catalog stats page stored under `page`, following
    /// successor after successor: `None` where none applies.
    async fn stats_page(&self, _page: &rtdb_storage::ObjectKey) -> Result<Option<bytes::Bytes>> { Ok(None) }
}

/// No successor applies: what a catalog follows before its holder names the reading database.
#[derive(Debug)]
pub struct NoSuccessors;

#[async_trait::async_trait]
impl Successors for NoSuccessors {
    async fn follow(&self, file: &Arc<publication::File>) -> Result<Option<Arc<publication::File>>> { Ok(Some(Arc::clone(file))) }

    fn none_apply(&self) -> bool { true }
}
