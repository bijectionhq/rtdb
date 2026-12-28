#![feature(proc_macro_hygiene)]

extern crate self as rtdb_lang;
extern crate self as rtdb_plan;
extern crate self as rtdb_sql_syntax;

#[path = "../../../rust/crates/lang/src/scalar_id.rs"]
mod scalar_id;
pub use scalar_id::{ExtensionFnId, ScalarId};
#[path = "../../../rust/crates/lang/src/call_id.rs"]
mod call_id;
pub use call_id::{AggregateId, Resolved, TableFnId, WindowId};
#[path = "../../../rust/crates/lang/src/aggregate/spatial.rs"]
mod spatial;
#[path = "../../../rust/crates/plan/src/relation/aggregate_op.rs"]
mod aggregate_op;
pub use aggregate_op::{AggregateOp, PercentileKind};
#[path = "../../../rust/crates/sql-syntax/src/parser_step.rs"]
mod parser_step;
pub mod ast { pub use crate::parser_step::{IsTest, NiladicFunction, PeriodPredicateKind}; }
#[path = "../../../rust/crates/sql/src/expression/expression_step.rs"]
mod expression_step;
#[path = "../../../rust/crates/sql/src/expression/lowering_step.rs"]
mod lowering_step;
#[path = "../../../rust/crates/sql/src/expression/call_step.rs"]
mod call_step;

fn main() {}
