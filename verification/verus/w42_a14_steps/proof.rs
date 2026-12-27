#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;
extern crate self as rtdb_plan;

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;
pub use scalar_id::ScalarId;
#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
pub use binary_op::BinaryOp;

#[path = "../../../rust/crates/eval/src/program/program_w42_step.rs"]
mod program_w42_step;

mod laws;

fn main() {}
