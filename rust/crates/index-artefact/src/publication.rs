use rtdb_format::log::proto::ArtefactRecord;
use rtdb_types::{TableRef, kernel::ObjectName, object_keys::TrieKey};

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
