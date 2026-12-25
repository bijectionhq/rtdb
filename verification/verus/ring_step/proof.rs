#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/keys/src/key_state.rs"]
pub mod key_state;
#[path = "../../../rust/crates/keys/src/keyrings/swap_answer.rs"]
mod swap_answer;
#[path = "../../../rust/crates/keys/src/keyrings/ring_step.rs"]
mod ring_step;

mod laws;

fn main() {}
