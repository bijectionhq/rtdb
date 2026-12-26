#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/ipc/record_spans_step.rs"]
mod record_spans_step;
#[path = "../../../rust/crates/sql/src/syntax_walk_step.rs"]
mod syntax_walk_step;
#[path = "../../../rust/crates/query/src/trace_step.rs"]
mod trace_step;
#[path = "../../../rust/crates/typed/src/read/series_step.rs"]
mod series_step;
#[path = "../../../rust/crates/erasure/src/storage_step.rs"]
mod storage_step;

mod laws;

fn main() {}
