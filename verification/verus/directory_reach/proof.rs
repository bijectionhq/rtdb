#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;

#[path = "../../../rust/crates/adapter-server/src/verbs/directory/census_step.rs"]
mod census_step;
#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/owner_counters_step.rs"]
mod owner_counters_step;
mod laws;
#[path = "../../../rust/crates/adapter-server/src/cell/heads/route/reach_step.rs"]
mod reach_step;

fn main() {}
