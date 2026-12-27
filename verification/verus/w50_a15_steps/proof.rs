#![feature(proc_macro_hygiene)]
#![forbid(unsafe_code)]

#[path = "../../../rust/crates/reclaim/src/removal_w50_step.rs"]
mod removal_w50_step;
#[path = "../../../rust/crates/reclaim/src/disposal_w50_step.rs"]
mod disposal_w50_step;
#[path = "../../../rust/crates/reclaim/src/reach_w50_step.rs"]
mod reach_w50_step;
#[path = "../../../rust/crates/fold-persisted/src/read_w50_step.rs"]
mod read_w50_step;
#[path = "../../../rust/crates/pool-feed/src/page_step.rs"]
mod page_step;

mod laws;

fn main() {}
