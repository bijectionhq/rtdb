use crate::{Decision, PublishRecord};
use rtdb_value::error::Result;

/// Where a builder of derived files submits the publication recording them: the leader's writer in replication's default
/// mode, the database's writer in Multi.
/// Resolves once the catalog has folded the publication, with its decision; `AlreadyApplied` and `InputNotLive` are
/// outcomes rather than errors, and on `InputNotLive` the builder retries on the file that superseded the trie.
#[async_trait::async_trait]
pub trait DerivedPublisher: Send + Sync {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision>;
}
