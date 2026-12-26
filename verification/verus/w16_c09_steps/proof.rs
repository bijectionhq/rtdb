#![feature(proc_macro_hygiene)]

extern crate self as rtdb_sql_syntax;

#[path = "../../../rust/crates/sql-syntax/src/transaction_option.rs"]
mod transaction_option;
pub mod ast {
    pub use crate::transaction_option::TransactionOptionName;
}

#[path = "../../../rust/crates/plan/src/can_fail_step.rs"]
mod can_fail_step;
#[path = "../../../rust/crates/sql/src/control_step.rs"]
mod control_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/feed_step.rs"]
mod feed_step;
#[path = "../../../rust/crates/fold-persisted/src/persisted/read_set/feed/window.rs"]
mod window;
#[path = "../../../rust/crates/native-api/src/transact_step.rs"]
mod transact_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/disposal_evidence_step.rs"]
mod disposal_evidence_step;
#[path = "../../../rust/crates/geometry/src/predicates/box_relation_step.rs"]
mod box_relation_step;

mod laws;

fn main() {}
