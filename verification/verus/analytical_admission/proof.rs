#![feature(proc_macro_hygiene)]

extern crate self as rtdb_value;

#[path = "../../../rust/crates/value/src/lex.rs"]
mod lex;
mod laws;

#[path = "../../../rust/crates/analytical-client/src/admission/reply_step.rs"]
mod reply_step;

fn main() {}
