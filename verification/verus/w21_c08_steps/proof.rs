#![feature(proc_macro_hygiene)]

extern crate self as rtdb_storage_encoding;
extern crate self as rtdb_value;
extern crate self as rtdb_typed_model;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/byte_order_keys.rs"]
pub mod byte_order_keys;
#[path = "../../../rust/crates/scalar/src/lex_native.rs"]
pub mod lex_native;
#[path = "../../../rust/crates/storage-encoding/src/algebra/heap.rs"]
pub mod algebra_heap;
pub mod algebra { pub use crate::algebra_heap as heap; }

#[path = "../../../rust/crates/query/src/sections/ordered_merge/selection.rs"]
mod selection;
#[path = "../../../rust/crates/query/src/sections/ordered_merge/candidate.rs"]
mod candidate;

#[path = "../../../rust/crates/storage-encoding/src/logical/time_unit.rs"]
pub mod time_unit;
#[path = "../../../rust/crates/storage-encoding/src/logical/scalar_type.rs"]
pub mod scalar_type;
pub mod logical {
    pub use crate::{scalar_type::{IntervalUnit, ScalarType}, time_unit::TimeUnit};
}

#[path = "../../../rust/crates/adapter-api/src/evidence/reply_step.rs"]
mod reply_step;
#[path = "../../../rust/crates/adapter-feeds/src/scope_filter/scope_filter_step.rs"]
mod scope_filter_step;
#[path = "../../../rust/crates/index-witness/src/footprint/footprint_step.rs"]
mod footprint_step;
#[path = "../../../rust/crates/plan/src/rules/equalities/equality_step.rs"]
mod equality_step;

mod laws;

pub(crate) mod ordered_merge {
    pub(crate) use crate::selection;
}

fn main() {}
