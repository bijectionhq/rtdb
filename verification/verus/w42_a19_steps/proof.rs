#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/cell/src/peer/ask_step.rs"]
mod ask_step;
use ask_step::Asks;
#[path = "../../../rust/crates/cell/src/peer/node/node_w42_step.rs"]
mod node_w42_step;

mod laws;

fn main() {}
