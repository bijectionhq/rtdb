use crate::error::{Code, IncorrectKind, Kind};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const OVERFLOW_ERROR: Code = Code {
    detail: None, name: "rtdb.lang/overflow-error", kind: Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const UNSIGNED_RANGE: Code = Code {
    detail: None, name: "rtdb/unsigned-range", kind: Kind::Incorrect(IncorrectKind::NumericValueOutOfRange),
};

#[cfg_attr(verus_keep_ghost, vstd::prelude::verus_spec)]
pub const INVALID_KEY_RANGE: Code = Code { detail: None, name: "rtdb/invalid-key-range", kind: Kind::Incorrect(IncorrectKind::Invalid) };
