#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/embedded/src/replica/replica_step.rs"]
mod replica_step;
#[path = "../../../rust/crates/cell-custody/src/keeper_releases/keeper_releases_w32_step.rs"]
mod keeper_releases_w32_step;

mod laws;

fn main() {}
