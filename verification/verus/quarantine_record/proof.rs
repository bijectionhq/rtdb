#![feature(proc_macro_hygiene)]

extern crate self as rtdb_store;
extern crate self as rtdb_scalar;

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub mod register {
    pub use crate::exchange::Ruling;
}

#[path = "../../../rust/crates/scalar/src/lex.rs"]
pub mod lex;
#[path = "../../../rust/crates/cell-registers/src/records/quarantine/step.rs"]
mod step;

mod laws;

fn main() {}
