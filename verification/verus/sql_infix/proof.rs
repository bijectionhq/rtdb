#![feature(proc_macro_hygiene)]

extern crate self as rtdb_sql_syntax;
extern crate self as rtdb_plan;

#[path = "../../../rust/crates/plan/src/binary_op.rs"]
mod binary_op;
pub use binary_op::BinaryOp;
#[path = "../../../rust/crates/sql-syntax/src/precedence.rs"]
pub mod precedence;
#[path = "../../../rust/crates/sql-syntax/src/infix.rs"]
mod infix;
pub mod ast { pub use crate::infix::BinaryOp; }
#[path = "../../../rust/crates/sql/src/infix_step.rs"]
mod infix_step;

mod laws;

fn main() {}
