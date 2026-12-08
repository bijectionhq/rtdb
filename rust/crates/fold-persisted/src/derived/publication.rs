use rtdb_format::trie::proto::ArtefactRecord;
use crate::catalog::PublishRecord;
use crate::catalog::Decision;
use {rtdb_value::{error::Result, id::TableRef}, rtdb_budget::kernel::ObjectName, rtdb_columnar::object_keys::TrieKey};

/// The file an artefact is built over.
pub enum DerivedInput {
    Keyed,
    Published(ObjectName),
}

/// The catalog answers needed to publish or replace a derived artefact.
pub trait DerivedCatalog: Send + Sync {
    fn derived_input(&self, table: &TableRef, trie: &TrieKey) -> Option<DerivedInput>;

    fn rebuilt_files(&self, table: &TableRef, trie: &TrieKey, definition: &ArtefactRecord) -> Vec<ObjectName>;
}

/// Where a builder of derived files submits the publication recording them: the leader's writer in replication's default
/// mode, the database's writer in Multi.
/// Resolves once the catalog has folded the publication, with its decision; `AlreadyApplied` and `InputNotLive` are
/// outcomes rather than errors, and on `InputNotLive` the builder retries on the file that superseded the trie.
#[async_trait::async_trait]
pub trait DerivedPublisher: Send + Sync {
    async fn publish_derived(&self, record: PublishRecord) -> Result<Decision>;
}
