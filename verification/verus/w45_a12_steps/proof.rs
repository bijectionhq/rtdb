#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/value/src/outcome.rs"]
pub mod outcome;
#[path = "../../../rust/crates/value/src/error/kind.rs"]
pub mod kind;
#[path = "../../../rust/crates/value/src/error/public.rs"]
pub mod public;

use kind::Overload;

#[path = "../../../rust/crates/value/src/error_w43_step.rs"]
mod error_w43_step;

mod laws;

fn main() {}
