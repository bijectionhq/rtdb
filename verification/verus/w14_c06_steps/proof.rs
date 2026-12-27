#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/writer/src/recovery/recovery_step.rs"]
mod recovery_step;
#[path = "../../../rust/crates/writer/src/opener/opener_step.rs"]
mod opener_step;
#[path = "../../../rust/crates/typed-model/src/series_buckets/bucket_step.rs"]
mod bucket_step;
#[path = "../../../rust/crates/served/src/served/served_step.rs"]
mod served_step;
#[path = "../../../rust/crates/telemetry/src/metrics/registry_step.rs"]
mod registry_step;
#[path = "../../../rust/crates/text/src/text_step.rs"]
mod text_step;

mod laws;

fn main() {}
