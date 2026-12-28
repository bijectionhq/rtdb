#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/truth.rs"]
pub mod truth;
#[path = "../../../rust/crates/scalar/src/float_bits.rs"]
pub mod float_bits;
#[path = "../../../rust/crates/scalar/src/scalar_order.rs"]
pub mod scalar_order;
#[path = "../../../rust/crates/scalar/src/decimal_order.rs"]
pub mod decimal_order;
#[path = "../../../rust/crates/format-keys/src/ordered_index_key/family.rs"]
mod family;
#[path = "../../../rust/crates/format-keys/src/ordered_index_key_step.rs"]
mod ordered_index_key_step;
#[path = "../../../rust/crates/query-operators/src/scalar_key_step.rs"]
mod scalar_key_step;
#[path = "../../../rust/crates/columnar/src/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/query-scan/src/visibility_step.rs"]
mod visibility_step;
#[path = "../../../rust/crates/tx-contract/src/reservation/conflict_step.rs"]
mod reservation_step;
#[path = "../../../rust/crates/tx/src/reservation/touch.rs"]
mod touch;
#[path = "../../../rust/crates/domain/src/name_validation_step.rs"]
mod name_validation_step;

mod laws;

fn main() {}
