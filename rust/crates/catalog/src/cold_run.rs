use rtdb_unit_contract::key::ObjectKey;
use rtdb_format::IidPrefixRange;
use rtdb_format_keys::table_keys::TrieKey;
use rtdb_storage_encoding::{coord::Version, key_id::KeyId};
use rtdb_value::timestamp::Timestamp;

/// Original file and version line required for lineage-scoped erasure.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdSource {
    pub descriptor: Vec<u8>,
    pub source_catalog: rtdb_storage_encoding::coord::SpaceId,
    pub producer: rtdb_storage_encoding::coord::SpaceId,
    pub admitted: Version,
    /// The metadata object the descriptor resolved to, through the successors of the database that derived them, when
    /// the index sections a successor manifest recorded on it were derived (S6 in `spec/index.allium`). `None` until a
    /// successor manifest records one.
    pub sections_view: Option<ObjectKey>,
}

/// Per-run metadata stored inside an immutable [`crate::ColdManifest`] object.
///
/// Supports both `.parquet` and `.arrow` (as well as content-addressed `~objects/...`) data keys and optional
/// compartment-aligned erasure unit attribution. A run's page view is its source descriptor's; an erase that reaches a
/// cold run publishes lineage successors for it and never edits the manifest, whose only erasure change is the
/// settlement of `erase_settled_through` (`spec/erasure.allium` `SettleColdErasure`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ColdRunEntry {
    pub source: Option<ColdSource>,
    pub trie_key: TrieKey,
    pub data_key: ObjectKey,
    pub meta_key: ObjectKey,
    pub min_system_from: Timestamp,
    pub max_system_from: Timestamp,
    pub min_recency: Timestamp,
    pub max_recency: Timestamp,
    pub byte_len: u64,
    pub meta_byte_len: Option<u64>,
    pub data_sha256: Option<[u8; 32]>,
    pub meta_sha256: Option<[u8; 32]>,
    pub first: Option<Version>,
    pub compartment_unit: Option<KeyId>,
    pub erase_settled_through: Version,
    pub iids: Option<IidPrefixRange>,
}
