#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/query/src/join_statistics_step.rs"]
mod join_statistics_step;
#[path = "../../../rust/crates/host/src/metrics/meter_step.rs"]
mod meter_step;
#[path = "../../../rust/crates/typed/src/count_contributors_step.rs"]
mod count_contributors_step;
#[path = "../../../rust/crates/host/src/config/authentication_step.rs"]
mod authentication_step;

mod laws;

fn main() {}
