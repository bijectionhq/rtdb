#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell-membership/src/frame_step.rs"]
mod frame_step;
#[path = "../../../rust/crates/cell-records/src/records/routes/feed_step.rs"]
mod feed_step;
#[path = "../../../rust/crates/host/src/metric_export/otlp/otlp_step.rs"]
mod otlp_step;

mod laws;

fn main() {}
