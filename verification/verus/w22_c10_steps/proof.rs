#![feature(proc_macro_hygiene)]

extern crate self as rtdb_ipc;
extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;
#[path = "../../../rust/crates/scalar/src/big_endian.rs"]
mod big_endian;
#[path = "../../../rust/crates/adapter-api/src/typed/table_versions/frame_step.rs"]
mod frame_step;

#[path = "../../../rust/crates/columnar/src/documents/canonical_step.rs"]
mod canonical_step;
#[path = "../../../rust/crates/ipc/src/admission_step.rs"]
pub mod admission_step;
#[path = "../../../rust/crates/ipc/src/allocation.rs"]
pub mod allocation;
#[path = "../../../rust/crates/pgwire/src/codec/copy_input_step.rs"]
mod copy_input_step;
#[path = "../../../rust/crates/ipc/src/arrow_tail.rs"]
mod arrow_tail;
#[path = "../../../rust/crates/index/src/coverage_step.rs"]
mod coverage_step;
#[path = "../../../rust/crates/tx-derive/src/typed/placer_step.rs"]
mod placer_step;

mod laws;

fn main() {}
