//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{BusyKind, Code, FaultKind, IncorrectKind, Kind, UnsupportedKind, LimitKind};

pub const REGISTER: Code = Code::new(
    "rtdb.census/register",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ARROW_SCHEMA: Code = Code::new(
    "rtdb.format/arrow-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COL_META_FLOAT_PRECISION: Code = Code::new(
    "rtdb.format/col-meta-float-precision",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_TYPE: Code = Code::new(
    "rtdb.format/col-meta-type",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const COL_META_UNSIGNED_INT: Code = Code::new(
    "rtdb.format/col-meta-unsigned-int",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const DECIMAL_METADATA: Code = Code::new(
    "rtdb.format/decimal-metadata",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const ENTITY_HISTORY: Code = Code::new(
    "rtdb.format/entity-history",
    Kind::Fault(FaultKind::Internal),
);
pub const FRAME_DIGEST: Code = Code::new(
    "rtdb.format/frame-digest",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_ARTEFACT_PACK: Code = Code::new(
    "rtdb.format/invalid-artefact-pack",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ARTEFACT_SCOPE: Code = Code::new(
    "rtdb.format/invalid-artefact-scope",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_BLOOM: Code = Code::new(
    "rtdb.format/invalid-bloom",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_BUILD_ID: Code = Code::new(
    "rtdb.format/invalid-build-id",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_CATALOG: Code = Code::new(
    "rtdb.format/invalid-catalog",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_COLUMN_METADATA: Code = Code::new(
    "rtdb.format/invalid-column-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_EVENT_DATA: Code = Code::new(
    "rtdb.format/invalid-event-data",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_HLL: Code = Code::new(
    "rtdb.format/invalid-hll",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// R87 X.37.1: an `Xact` share whose kind is absent (pre-cutover bytes) or names a role this build does not know. The
/// refusal's `reason` context says which: `xact-share-kind-absent` or `xact-share-kind-unknown`.
pub const FORMAT_UNSUPPORTED: Code = Code::new(
    "rtdb/format-unsupported",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
/// R87 X.37.1: an `Xact` whose shares break the role table (a broken role, a participant named twice, or no single
/// Coordinator share naming its coordinator).
pub const LOG_CORRUPTED: Code = Code::new(
    "rtdb/log-corrupted",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_LOG_ENVELOPE: Code = Code::new(
    "rtdb.format/invalid-log-envelope",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_MEMORY_TRIE: Code = Code::new(
    "rtdb.format/invalid-memory-trie",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_TRIE_KEY: Code = Code::new(
    "rtdb.format/invalid-trie-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_TRIE_METADATA: Code = Code::new(
    "rtdb.format/invalid-trie-metadata",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const METADATA_FLAVOUR: Code = Code::new(
    "rtdb.format/metadata-flavour",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const NON_BYTE_BLOOM: Code = Code::new(
    "rtdb.format/non-byte-bloom",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PAGE_DIRECTORY: Code = Code::new(
    "rtdb.format/page-directory",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PATCHED_PAGE_OUTGROWN: Code = Code::new(
    "rtdb.format/patched-page-outgrown",
    Kind::Fault(FaultKind::Internal),
);
pub const RUN_INDEX: Code = Code::new(
    "rtdb.format/run-index",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const RUN_INDEX_PREFIX: Code = Code::new(
    "rtdb.format/run-index-prefix",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_NAME: Code = Code::new(
    "rtdb.index/invalid-name",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_DECODE: Code = Code::new(
    "rtdb.query/fragment-decode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_ENCODE: Code = Code::new(
    "rtdb.query/fragment-encode",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_PATH: Code = Code::new(
    "rtdb.query/iid-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_IID_FILTER: Code = Code::new(
    "rtdb.trie/invalid-iid-filter",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BYTE_RESERVATION: Code = Code::new(
    "rtdb.tx/byte-reservation",
    Kind::Fault(FaultKind::Internal),
);
pub const INVALID_BASIS: Code = Code::new(
    "rtdb.value/invalid-basis",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ALLOCATION_FAILED: Code = Code::new(
    "rtdb/allocation-failed",
    Kind::Busy(BusyKind::ResourceExhausted),
);
pub const TRIE_BRANCH: Code = Code::new(
    "rtdb/trie-branch",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_DEPTH: Code = Code::new(
    "rtdb/trie-depth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_LEVEL_BITS: Code = Code::new(
    "rtdb/trie-level-bits",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_LIMITS: Code = Code::new(
    "rtdb/trie-limits",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_PATH: Code = Code::new(
    "rtdb/trie-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_ROOT_PATH: Code = Code::new(
    "rtdb/trie-root-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_ROW_ORDER: Code = Code::new(
    "rtdb/trie-row-order",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_ROW_OVERFLOW: Code = Code::new(
    "rtdb/trie-row-overflow",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_ROW_PATH: Code = Code::new(
    "rtdb/trie-row-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_SIZE: Code = Code::new(
    "rtdb/trie-size",
    Kind::Incorrect(IncorrectKind::LimitExceeded(LimitKind::Program)),
);
pub const TRIE_SORT_ALLOCATION: Code = Code::new(
    "rtdb/trie-sort-allocation",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const COW_TREE: Code = Code::new(crate::cow_page::COW_TREE_ERROR, Kind::Fault(FaultKind::Internal));
pub const RECORD_EXTENSION_UNSUPPORTED: Code = Code::new("rtdb.format/record-extension-unsupported", Kind::Unsupported(UnsupportedKind::Unsupported));
pub const UNPARSEABLE_ARROW_FILE: Code = Code::new(
    "rtdb.format/unparseable-arrow-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const UNPARSEABLE_PARQUET_FILE: Code = Code::new(
    "rtdb.format/unparseable-parquet-file",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_PARQUET: Code = Code::new(
    "rtdb.format/invalid-parquet",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const NEGATIVE_POSITION: Code = Code::new(
    "rtdb.format/negative-position",
    Kind::Incorrect(IncorrectKind::Invalid),
);

pub const ORDERED_INDEX_KEY: Code = Code::new(
    "rtdb.ordered-index/format",
    Kind::Fault(FaultKind::Internal),
);
pub const ENCODE_ANOMALY: Code = Code::new("rtdb.format/encode-anomaly", Kind::Fault(FaultKind::Internal));
pub const INVALID_ANOMALY: Code = Code::new("rtdb.format/invalid-anomaly", Kind::Incorrect(IncorrectKind::Invalid));

pub const INVALID_VECTOR_PARTITION: Code = Code::new(
    "rtdb.vector/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_SPATIAL_PARTITION: Code = Code::new(
    "rtdb.spatial/invalid-partition",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A compressed segment bitmap (`rtdb.segment-bitmap.v1`) whose bytes are not its canonical wire form.
pub const SEGMENT_BITMAP: Code = Code::new(
    "rtdb.format/segment-bitmap",
    Kind::Incorrect(IncorrectKind::Invalid),
);
/// A Gorilla XOR float stream (`RTDBTS01` value chunk) whose bits are not its canonical encoding.
pub const XOR_FLOAT_STREAM: Code = Code::new(
    "rtdb.format/xor-float-stream",
    Kind::Incorrect(IncorrectKind::Invalid),
);
