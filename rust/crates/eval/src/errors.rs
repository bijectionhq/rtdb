//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, IncorrectKind, Kind};

pub const BINARY_EFFECT: Code = Code::new(
    "rtdb.eval/binary-effect",
    Kind::Fault(FaultKind::Internal),
);
pub const BINARY_OP: Code = Code::new(
    "rtdb.eval/binary-op",
    Kind::Fault(FaultKind::Internal),
);
pub const BITNOT: Code = Code::new(
    "rtdb.eval/bitnot",
    Kind::Fault(FaultKind::Internal),
);
pub const COLUMN_INDEX: Code = Code::new(
    "rtdb.eval/column-index",
    Kind::Fault(FaultKind::Internal),
);
pub const EFFECT_IN_PROGRAM: Code = Code::new(
    "rtdb.eval/effect-in-program",
    Kind::Fault(FaultKind::Internal),
);
pub const EMPTY_PER_LEG: Code = Code::new(
    "rtdb.eval/empty-per-leg",
    Kind::Fault(FaultKind::Internal),
);
pub const MISSING_COLUMN: Code = Code::new(
    "rtdb.eval/missing-column",
    Kind::Fault(FaultKind::Internal),
);
pub const MISSING_CORRELATED_COLUMN: Code = Code::new(
    "rtdb.eval/missing-correlated-column",
    Kind::Fault(FaultKind::Internal),
);
pub const NEGATE: Code = Code::new(
    "rtdb.eval/negate",
    Kind::Fault(FaultKind::Internal),
);
pub const PROGRAM_SIZE: Code = Code::new(
    "rtdb.eval/program-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_ESCAPE_SEQUENCE: Code = Code::new(
    "rtdb.lang/invalid-escape-sequence",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const INVALID_REGEX: Code = Code::new(
    "rtdb.lang/invalid-regex",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARAMETER_SIZE: Code = Code::new(
    "rtdb.query/parameter-size",
    Kind::Incorrect(IncorrectKind::Invalid),
);
pub const PARAMETER_WIDTH: Code = Code::new(
    "rtdb.query/parameter-width",
    Kind::Incorrect(IncorrectKind::Invalid),
);
