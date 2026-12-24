//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

pub const CANDIDATE_IID: Code = Code::new(
    "rtdb.query/candidate-iid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const DROPPED_COLUMN_TYPE: Code = Code::new(
    "rtdb.query/dropped-column-type",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const EVENT_SCHEMA: Code = Code::new(
    "rtdb.query/event-schema",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_BASIS: Code = Code::new(
    "rtdb.query/fragment-basis",
    Kind::Unavailable(UnavailableKind::Unavailable),
);
pub const FRAGMENT_DEPTH: Code = Code::new(
    "rtdb.query/fragment-depth",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_PREDICATE: Code = Code::new(
    "rtdb.query/fragment-predicate",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ORDERED_IID_CAPACITY: Code = Code::new(
    "rtdb.query/ordered-iid-capacity",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_ORDER: Code = Code::new(
    "rtdb.query/page-order",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_PATH: Code = Code::new(
    "rtdb.query/page-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_PAGE_RANGE: Code = Code::new(
    "rtdb.query/scan-page-range",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_TASK_SIZE: Code = Code::new(
    "rtdb.query/scan-task-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const TRIE_PREFIX: Code = Code::new(
    "rtdb.query/trie-prefix",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const VERIFIER_IID: Code = Code::new(
    "rtdb.query/verifier-iid",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const ABSENT_PAGE: Code = Code::new(
    "rtdb.query/absent-page",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const BOUND_MERGE_EMPTY: Code = Code::new(
    "rtdb.query/bound-merge-empty",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FILE_COUNT: Code = Code::new(
    "rtdb.query/file-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const FRAGMENT_STATE: Code = Code::new(
    "rtdb.query/fragment-state",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const IID_PATH: Code = Code::new(
    "rtdb.query/iid-path",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const MISSING_TABLE_SLUG: Code = Code::new(
    "rtdb.query/missing-table-slug",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const OWNED_ENTITY_KEY: Code = Code::new(
    "rtdb.query/owned-entity-key",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_COUNT: Code = Code::new(
    "rtdb.query/page-count",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PAGE_SIZE: Code = Code::new(
    "rtdb.query/page-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_CANDIDATE_SIZE: Code = Code::new(
    "rtdb.query/scan-candidate-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_FILE_SIZE: Code = Code::new(
    "rtdb.query/scan-file-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_METADATA_SIZE: Code = Code::new(
    "rtdb.query/scan-metadata-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_PAGE_SIZE: Code = Code::new(
    "rtdb.query/scan-page-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_RANGES: Code = Code::new(
    "rtdb.query/scan-ranges",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_ROW_SIZE: Code = Code::new(
    "rtdb.query/scan-row-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_SELECTED_FILE_SIZE: Code = Code::new(
    "rtdb.query/scan-selected-file-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_SELECTOR_SIZE: Code = Code::new(
    "rtdb.query/scan-selector-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const SCAN_SUMMARY_SIZE: Code = Code::new(
    "rtdb.query/scan-summary-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
