#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/order/matching_step.rs"]
mod matching_step;
#[path = "../../../rust/crates/cell-registers/src/standing/lawful_step.rs"]
mod lawful_step;
#[path = "../../../rust/crates/cell-registers/src/standing/next_step.rs"]
mod next_step;
#[path = "../../../rust/crates/cell-custody/src/pool_kek/key_home_step.rs"]
mod pool_kek_step;

mod laws;

fn main() {}
