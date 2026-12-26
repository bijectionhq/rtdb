#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;
extern crate self as rtdb_sql_syntax;

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;
pub use scalar_id::{ExtensionFnId, ScalarId};
#[path = "../../../rust/crates/sql-syntax/src/parser_step.rs"]
mod parser_step;
pub mod ast { pub use crate::parser_step::{NiladicFunction, PeriodPredicateKind}; }
#[path = "../../../rust/crates/sql/src/expression/call_step.rs"]
mod call_step;

fn main() {}
