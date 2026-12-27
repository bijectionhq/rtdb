#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/client/src/pipeline/pipeline_w38_step.rs"]
mod pipeline_w38_step;
#[path = "../../../rust/crates/history/src/archive/archive_w38_step.rs"]
mod archive_w38_step;
#[path = "../../../rust/crates/outbound/src/egress/egress_w38_step.rs"]
mod egress_w38_step;
#[path = "../../../rust/crates/trust/src/trust_roots/trust_roots_w38_step.rs"]
mod trust_roots_w38_step;
#[path = "../../../rust/crates/typed/src/read/minimum/minimum_w38_step.rs"]
mod minimum_w38_step;

mod laws;

fn main() {}
