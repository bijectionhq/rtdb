#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/format/src/ipc/record_spans_step.rs"]
mod record_spans_step;
#[path = "../../../rust/crates/unit-store/src/passthrough_step.rs"]
mod passthrough_step;
#[path = "../../../rust/crates/format/src/parquet/decimals_step.rs"]
mod decimals_step;
#[path = "../../../rust/crates/typed/src/query/fuse_step.rs"]
mod fuse_step;
#[path = "../../../rust/crates/geometry/src/measure_step.rs"]
mod measure_step;
#[path = "../../../rust/crates/plan/src/control_step.rs"]
mod control_step;

mod laws;

fn main() {}
