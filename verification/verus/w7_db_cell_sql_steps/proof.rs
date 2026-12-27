#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/database/src/serving/serving_step.rs"]
pub mod serving_step;

#[path = "../../../rust/crates/adapter-feeds/src/feeds/adapter_changes_step.rs"]
pub mod adapter_changes_step;

#[path = "../../../rust/crates/adapter-api/src/typed_step.rs"]
pub mod typed_step;

#[path = "../../../rust/crates/cell/src/agent/residency_step.rs"]
pub mod residency_step;

#[path = "../../../rust/crates/sql-syntax/src/parser_step.rs"]
pub mod parser_step;

mod laws;

fn main() {}
