#![feature(proc_macro_hygiene)]

#[path = "../../../rust/crates/typed/src/read/first_expiry/proved.rs"]
mod proved;
#[path = "../../../rust/crates/typed/src/read/first_expiry/first_expiry_step.rs"]
mod first_expiry_step;
mod laws;

fn main() {}
