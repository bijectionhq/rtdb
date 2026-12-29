#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/adapter-feeds/src/feeds/feed/change_step.rs"]
mod change_step;
#[path = "../../../rust/crates/changes/src/changes/delivery.rs"]
mod delivery;
#[path = "../../../rust/crates/query/src/changes/feed_hold_step.rs"]
mod feed_hold_step;
mod laws;

fn main() {}
