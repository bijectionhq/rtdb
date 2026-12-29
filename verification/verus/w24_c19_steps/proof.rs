#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx-contract/src/unexplained_step.rs"]
mod unexplained_step;
#[path = "../../../rust/crates/series/src/series_resample_step.rs"]
mod series_resample_step;
#[path = "../../../rust/crates/gc/src/retirement_seals_step.rs"]
mod retirement_seals_step;
#[path = "../../../rust/crates/changes/src/changes/transition_step.rs"]
mod transition_step;
#[path = "../../../rust/crates/query/src/sections/read/analytics_step.rs"]
mod analytics_step;

mod laws;

fn main() {}
