#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/context/context_step.rs"]
mod context_step;
#[path = "../../../rust/crates/typed-memory/src/memory/deadlines_step.rs"]
mod deadlines_step;
#[path = "../../../rust/crates/typed-memory/src/memory/pending_step.rs"]
mod pending_step;
#[path = "../../../rust/crates/lang/src/collection_step.rs"]
mod collection_step;
#[path = "../../../rust/crates/lang/src/context/cancellation.rs"]
mod cancellation;
#[path = "../../../rust/crates/lang/src/value_ops_step.rs"]
mod value_ops_step;
#[path = "../../../rust/crates/lang/src/catalog_step.rs"]
mod catalog_step;
#[path = "../../../rust/crates/sql/src/bind_step.rs"]
mod bind_step;
#[path = "../../../rust/crates/query-operators/src/expression_execution_step.rs"]
mod expression_execution_step;
#[path = "../../../rust/crates/typed-engine/src/maintained/fused_top_k_step.rs"]
mod fused_top_k_step;
#[path = "../../../rust/crates/typed-engine/src/query/window/window_step.rs"]
mod window_step;

mod laws;

fn main() {}
