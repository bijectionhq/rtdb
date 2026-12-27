#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/value/src/domain/declared.rs"]
mod declared;
mod domain { pub use crate::declared::*; }
#[path = "../../../rust/crates/adapter-api/src/typed/epochs/epoch_step.rs"]
mod epoch_step;

#[path = "../../../rust/crates/columnar/src/documents/canonical_step.rs"]
mod canonical_step;
#[path = "../../../rust/crates/format/src/ipc/admission_step.rs"]
mod admission_step;
#[path = "../../../rust/crates/format/src/ipc/allocation.rs"]
mod allocation;
#[path = "../../../rust/crates/format/src/ipc/copy_input_step.rs"]
mod copy_input_step;
#[path = "../../../rust/crates/format/src/ipc/pages_step.rs"]
mod pages_step;
#[path = "../../../rust/crates/index/src/coverage_step.rs"]
mod coverage_step;
#[path = "../../../rust/crates/tx/src/typed/placer_step.rs"]
mod placer_step;

mod laws;

fn main() {}
