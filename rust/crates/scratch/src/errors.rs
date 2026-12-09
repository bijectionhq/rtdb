//! The codes this crate raises, each bound to its kind at declaration.

use rtdb_value::error::{Code, FaultKind, Kind};

pub const RANDOMNESS: Code = Code::new(
    "rtdb.crypt/randomness",
    Kind::Fault(FaultKind::Internal),
);
