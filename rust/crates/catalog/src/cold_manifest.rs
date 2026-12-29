//! Cold manifest records, storage and offload results.

pub use crate::manifest::{
    COLD_MANIFEST_VERSION, ColdArchiveRoot, ColdManifest, ColdManifestSummary, ColdRunEntry, ColdSource,
    MAX_COLD_MANIFEST_RUNS, holds_none_below, load_cold_manifest, put_cold_manifest, read_cold_manifest,
};
pub use crate::trie_catalog::ColdOffloadOutcome;
