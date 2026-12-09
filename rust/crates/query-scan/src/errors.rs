//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, IncorrectKind, Kind, UnavailableKind};

pub const CANDIDATE_IID: Code = Code::new(
    "rtdb.query/candidate-iid",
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
