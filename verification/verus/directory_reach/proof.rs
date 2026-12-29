#![feature(proc_macro_hygiene)]

extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/scalar/src/text_order.rs"]
pub mod text_order;

mod laws;
#[path = "../../../rust/crates/adapter-services/src/cell/heads/route/reach_step.rs"]
mod reach_step;

fn main() {}
