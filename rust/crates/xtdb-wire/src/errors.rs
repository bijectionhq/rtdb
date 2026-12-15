//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind, UnsupportedKind};

pub const ALLOCATION_OVERFLOW: Code = Code::new(
    "rtdb.xtdb-wire/allocation-overflow",
    Kind::Fault(FaultKind::Internal),
);
pub const CLOJURE_FORM: Code = Code::new(
    "rtdb.xtdb-wire/clojure-form",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const INVALID_TRANSIT: Code = Code::new(
    "rtdb.xtdb-wire/invalid-transit",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const JSON_PARSE: Code = Code::new(
    "rtdb.xtdb-wire/json-parse",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const KEY_FN: Code = Code::new(
    "rtdb.xtdb-wire/key-fn",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const LINK: Code = Code::new(
    "rtdb.xtdb-wire/link",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const PATH: Code = Code::new(
    "rtdb.xtdb-wire/path",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const THROWABLE: Code = Code::new(
    "rtdb.xtdb-wire/throwable",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const TX_KEY: Code = Code::new(
    "rtdb.xtdb-wire/tx-key",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNKNOWN_TAG: Code = Code::new(
    "rtdb.xtdb-wire/unknown-tag",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
pub const UNSUPPORTED_MAP_KEY: Code = Code::new(
    "rtdb.xtdb-wire/unsupported-map-key",
    Kind::Unsupported(UnsupportedKind::Unsupported),
);
