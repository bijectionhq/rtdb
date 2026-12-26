#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query-operators/src/scalar_key_step.rs"]
mod scalar_key_step;
#[path = "../../../rust/crates/columnar/src/schema_step.rs"]
mod schema_step;
#[path = "../../../rust/crates/query-scan/src/visibility_step.rs"]
mod visibility_step;
#[path = "../../../rust/crates/typed/src/reservation_step.rs"]
mod reservation_step;
#[path = "../../../rust/crates/domain/src/name_validation_step.rs"]
mod name_validation_step;

mod laws;

fn main() {}
