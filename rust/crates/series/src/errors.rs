//! The error codes `rtdb-series` raises, each bound to its `Kind` at declaration.

use rtdb_value::error::{Code, public};

pub const INVALID_PREDICATE: Code = public::INVALID_PREDICATE.named("rtdb.adapter/invalid-predicate");
