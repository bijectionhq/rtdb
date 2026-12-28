#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/local-log/src/journal/journal_step.rs"]
mod journal_step;
#[path = "../../../rust/crates/typed-memory/src/replication/population/population_step.rs"]
mod population_step;
#[path = "../../../rust/crates/query/src/sections/read/read_w32_step.rs"]
mod read_w32_step;

mod laws;

fn main() {}
