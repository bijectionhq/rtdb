#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/store/src/register/exchange.rs"]
mod exchange;
pub(crate) use exchange::Ruling;

#[path = "../../../rust/crates/store/src/register/numbered_edit.rs"]
mod numbered_edit;

mod laws;

fn main() {}
