#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/tx/src/unexplained_step.rs"]
mod unexplained_step;
#[path = "../../../rust/crates/typed/src/series_resample_step.rs"]
mod series_resample_step;
#[path = "../../../rust/crates/erasure/src/passes/collection/retirement_seals_step.rs"]
mod retirement_seals_step;
#[path = "../../../rust/crates/typed/src/changes/transition_step.rs"]
mod transition_step;
#[path = "../../../rust/crates/typed/src/read/analytics_step.rs"]
mod analytics_step;

mod laws;

fn main() {}
