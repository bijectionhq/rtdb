//! The error codes this crate raises, each bound to its kind where it is declared.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, InterruptedKind, Kind, UnsupportedKind};

pub const ADMISSION: Code = Code::new("rtdb.index/admission", Kind::Fault(FaultKind::Internal));
pub const CANCELLED: Code = Code::new("rtdb.derived/cancelled", Kind::Interrupted(InterruptedKind::Cancelled));
/// A cold manifest or cold-archive transition is malformed or violates cold-manifest invariants.
pub const COLD_MANIFEST: Code = Code::new("rtdb.catalog/cold-manifest", Kind::Fault(FaultKind::Internal));
pub const DERIVED_OVER_UNKNOWN_TRIE: Code =
    Code::new("rtdb.index/derived-over-unknown-trie", Kind::Incorrect(IncorrectKind::Invalid));
/// A write was refused because the database's physical removal is behind its deadlines and reprioritizing it did not bring it
/// inside them (SHARD-v2 §5.1 K11): retry once the removal job has caught up. Never raised for an erase.
pub const ERASURE_BEHIND: Code = Code::new("rtdb/erasure-behind", Kind::Busy(BusyKind::ErasureBehind));
pub const INVALID_PUBLICATION: Code =
    Code::new("rtdb.format/invalid-publication", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_ROW: Code = Code::new("rtdb.census/invalid-row", Kind::Fault(FaultKind::Internal));
pub const INVALID_TABLE_CATALOG: Code =
    Code::new("rtdb.index/invalid-table-catalog", Kind::Incorrect(IncorrectKind::Invalid));
pub const INVALID_TRIE_CATALOG: Code =
    Code::new("rtdb.index/invalid-trie-catalog", Kind::Incorrect(IncorrectKind::Invalid));
pub const PLACEMENT_IMMUTABLE: Code =
    Code::new(rtdb_value::id::PLACEMENT_IMMUTABLE, Kind::Incorrect(IncorrectKind::Invalid));
/// A held copy or a held posting predates its hold's unit (retention-hold contract, SHARD-v2 R75): refused, never read through a shim
/// and never backfilled. Zero users; the database is reinstalled.
pub const PRE_CUTOVER_HELD: Code = Code::new("rtdb.held/pre-cutover", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const READ_ADMISSION: Code = Code::new("rtdb.index/read-admission", Kind::Incorrect(IncorrectKind::Invalid));
pub const TRIE_OBJECT_KEY: Code = Code::new("rtdb.index/trie-object-key", Kind::Fault(FaultKind::Internal));
/// A file's unit-fingerprint set is not in its wire form (SHARD-v2 §5.1 K11).
pub const UNIT_SET: Code = Code::new("rtdb.catalog/unit-set", Kind::Fault(FaultKind::Internal));
/// A unit segment index is not in its wire form (SHARD-v2 §5.1 K11).
pub const UNIT_SEGMENT_INDEX: Code = Code::new("rtdb.catalog/unit-segment-index", Kind::Fault(FaultKind::Internal));
pub const UNPUBLISHED_LIMIT: Code = Code::new("rtdb.index/unpublished-limit", Kind::Incorrect(IncorrectKind::Invalid));
pub const PAGE_KEY: Code = Code::new("rtdb.catalog/page-key", Kind::Fault(FaultKind::Internal));
pub const ROOT_NAME: Code = Code::new("rtdb.catalog/root-name", Kind::Incorrect(IncorrectKind::Invalid));
pub const TOP_PAGE_KEY: Code = Code::new("rtdb.catalog/top-page-key", Kind::Incorrect(IncorrectKind::Invalid));
