#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/crypto/src/row_iid_step.rs"]
mod row_iid_step;
#[path = "../../../rust/crates/resolve/src/resolver_w29_step.rs"]
mod resolver_w29_step;
#[path = "../../../rust/crates/geometry/src/operation_space_step.rs"]
mod operation_space_step;
#[path = "../../../rust/crates/geometry/src/operations_w29_step.rs"]
mod operations_w29_step;
#[path = "../../../rust/crates/storage-encoding/src/decimal_text_step.rs"]
mod decimal_text_step;
#[path = "../../../rust/crates/storage-encoding/src/decimal_text_w29_step.rs"]
mod decimal_text_w29_step;

mod laws;

fn main() {}
